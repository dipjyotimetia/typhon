import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { ExecLoop, materialize } from "../src/adapter/execute.js";
import { type AdapterHandler, OutcomeError } from "../src/adapter/handler.js";
import {
  type ExecuteRequest,
  ExecuteRequestSchema,
  type ExecuteResponse,
  type Operation,
  OperationSchema,
  type Outcome,
  OutcomeStatus,
} from "../src/gen/typhon/adapter/v1/adapter_pb.js";

type OpInit = Omit<MessageInitShape<typeof OperationSchema>, "$typeName">;

const op = (id: number, extra: OpInit = {}): Operation =>
  create(OperationSchema, { opId: BigInt(id), kind: "echo", ...extra });

const frame = {
  op: (id: number, extra: OpInit = {}): ExecuteRequest =>
    create(ExecuteRequestSchema, { frame: { case: "operation", value: op(id, extra) } }),
  credit: (n: number): ExecuteRequest =>
    create(ExecuteRequestSchema, { frame: { case: "credit", value: { opCount: n } } }),
  cancel: (id: number): ExecuteRequest =>
    create(ExecuteRequestSchema, { frame: { case: "cancel", value: { target: { case: "opId", value: BigInt(id) } } } }),
  cancelUpTo: (id: number): ExecuteRequest =>
    create(ExecuteRequestSchema, {
      frame: { case: "cancel", value: { target: { case: "upToOpId", value: BigInt(id) } } },
    }),
};

/** A handler whose operations block until released, recording concurrency. */
function gated() {
  const release = new Map<bigint, () => void>();
  let running = 0;
  let peak = 0;
  const started: bigint[] = [];
  const handler: AdapterHandler = {
    describe: () => ({ name: "t", kinds: [{ name: "echo" }] }),
    execute: (o, ctx) =>
      new Promise((resolve, reject) => {
        running++;
        peak = Math.max(peak, running);
        started.push(o.opId);
        const done = () => {
          running--;
        };
        release.set(o.opId, () => {
          done();
          resolve({});
        });
        ctx.signal.addEventListener("abort", () => {
          done();
          reject(ctx.signal.reason);
        });
      }),
  };
  return { handler, release, started, peak: () => peak };
}

function outcomes(sent: ExecuteResponse[]): Outcome[] {
  return sent.flatMap((r) => (r.frame.case === "outcome" ? [r.frame.value] : []));
}

const tick = () => new Promise((r) => setTimeout(r, 0));

describe("ExecLoop", () => {
  it("answers a malformed or non-object result ERROR for that op only", async () => {
    const sent: ExecuteResponse[] = [];
    const handler: AdapterHandler = {
      describe: () => ({ name: "t", kinds: [{ name: "echo" }] }),
      // biome-ignore lint/suspicious/noExplicitAny: a JavaScript caller's mistakes.
      execute: async (o): Promise<any> => (o.opId === 1n ? { status: "OK" } : o.opId === 2n ? "done" : {}),
    };
    const loop = new ExecLoop(handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(3));
    for (let i = 1; i <= 3; i++) loop.onFrame(frame.op(i));
    await loop.close();
    const byId = new Map(outcomes(sent).map((o) => [o.opId, o.status]));
    expect(byId.get(1n)).toBe(OutcomeStatus.ERROR);
    expect(byId.get(2n)).toBe(OutcomeStatus.ERROR);
    expect(byId.get(3n)).toBe(OutcomeStatus.OK);
  });

  it("answers CANCELLED when a handler throws its own error after the abort", async () => {
    const sent: ExecuteResponse[] = [];
    class CanceledError extends Error {}
    const handler: AdapterHandler = {
      describe: () => ({ name: "t", kinds: [{ name: "echo" }] }),
      execute: (_o, ctx) =>
        new Promise((_resolve, reject) => {
          ctx.signal.addEventListener("abort", () => reject(new CanceledError("canceled")));
        }),
    };
    const loop = new ExecLoop(handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(1));
    loop.onFrame(frame.op(1));
    await tick();
    loop.onFrame(frame.cancel(1));
    await loop.close();
    expect(outcomes(sent).map((o) => o.status)).toEqual([OutcomeStatus.CANCELLED]);
  });

  it("runs no more operations than the credits it holds", async () => {
    const g = gated();
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(g.handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(2));
    for (let i = 1; i <= 5; i++) loop.onFrame(frame.op(i));
    await tick();
    expect(g.started).toEqual([1n, 2n]);
    expect(loop.stats().frame.value).toMatchObject({ queueDepth: 3, inFlightCount: 2 });
    g.release.get(1n)?.();
    await tick();
    // The host returns one credit per outcome.
    expect(outcomes(sent).map((o) => o.opId)).toEqual([1n]);
    loop.onFrame(frame.credit(1));
    await tick();
    expect(g.started).toEqual([1n, 2n, 3n]);
    expect(g.peak()).toBe(2);
    await loop.close(new DOMException("x", "AbortError"));
  });

  it("answers a queued operation CANCELLED at once and absorbs the refund credit", async () => {
    const g = gated();
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(g.handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(1));
    loop.onFrame(frame.op(1));
    loop.onFrame(frame.op(2));
    loop.onFrame(frame.op(3));
    await tick();
    loop.onFrame(frame.cancel(2));
    expect(outcomes(sent)).toHaveLength(1);
    expect(outcomes(sent)[0]).toMatchObject({ opId: 2n, status: OutcomeStatus.CANCELLED });
    // The host returns a credit for the cancelled outcome: it must not let
    // a second operation run beside op 1.
    loop.onFrame(frame.credit(1));
    await tick();
    expect(g.started).toEqual([1n]);
    g.release.get(1n)?.();
    loop.onFrame(frame.credit(1));
    await tick();
    expect(g.started).toEqual([1n, 3n]);
    expect(g.peak()).toBe(1);
    await loop.close(new DOMException("x", "AbortError"));
  });

  it("cancels up to an op id, running and queued, in op id order", async () => {
    const g = gated();
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(g.handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(1));
    for (let i = 1; i <= 4; i++) loop.onFrame(frame.op(i));
    await tick();
    loop.onFrame(frame.cancelUpTo(3));
    await tick();
    const got = outcomes(sent);
    expect(got.map((o) => [o.opId, o.status])).toEqual([
      [2n, OutcomeStatus.CANCELLED],
      [3n, OutcomeStatus.CANCELLED],
      [1n, OutcomeStatus.CANCELLED],
    ]);
    expect(loop.stats().frame.value).toMatchObject({ queueDepth: 1, errorCount: 3n });
    await loop.close(new DOMException("x", "AbortError"));
  });

  it("ignores a cancel with op id zero or no target", async () => {
    const g = gated();
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(g.handler, (r) => sent.push(r));
    loop.onFrame(frame.op(1));
    loop.onFrame(frame.cancel(0));
    loop.onFrame(frame.cancelUpTo(0));
    loop.onFrame(create(ExecuteRequestSchema, { frame: { case: "cancel", value: {} } }));
    expect(outcomes(sent)).toHaveLength(0);
    await loop.close();
  });

  it("answers an operation that waited past its deadline TIMEOUT without running it", async () => {
    const g = gated();
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(g.handler, (r) => sent.push(r));
    const past = BigInt(Date.now() - 1000) * 1_000_000n;
    loop.onFrame(frame.op(1, { deadlineUnixNano: past }));
    loop.onFrame(frame.credit(1));
    await tick();
    expect(g.started).toEqual([]);
    expect(outcomes(sent)[0]).toMatchObject({ opId: 1n, status: OutcomeStatus.TIMEOUT });
  });

  it("aborts a running operation with a TimeoutError after its deadline and grace", async () => {
    let reason: unknown;
    const handler: AdapterHandler = {
      describe: () => ({ name: "t", kinds: [{ name: "echo" }] }),
      execute: (_o, ctx) =>
        new Promise((_resolve, reject) => {
          ctx.signal.addEventListener("abort", () => {
            reason = ctx.signal.reason;
            reject(ctx.signal.reason);
          });
        }),
    };
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(handler, (r) => sent.push(r));
    // A deadline 20ms ahead: the operation starts, and the SDK aborts it
    // once the deadline plus the 1s grace has passed.
    loop.onFrame(frame.credit(1));
    loop.onFrame(frame.op(1, { deadlineUnixNano: BigInt(Date.now() + 20) * 1_000_000n }));
    await new Promise((r) => setTimeout(r, 1200));
    expect((reason as DOMException).name).toBe("TimeoutError");
    expect(outcomes(sent)[0]).toMatchObject({ opId: 1n, status: OutcomeStatus.TIMEOUT });
  });

  it("cancels running operations when the stream closes and waits for their outcomes", async () => {
    const g = gated();
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(g.handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(2));
    loop.onFrame(frame.op(1));
    loop.onFrame(frame.op(2));
    await tick();
    await loop.close(new DOMException("closed", "AbortError"));
    expect(outcomes(sent).map((o) => o.status)).toEqual([OutcomeStatus.CANCELLED, OutcomeStatus.CANCELLED]);
  });

  it("counts failures in stats", async () => {
    const handler: AdapterHandler = {
      describe: () => ({ name: "t", kinds: [{ name: "echo" }] }),
      execute: (o) => {
        if (o.opId === 2n) throw new Error("boom");
        return {};
      },
    };
    const sent: ExecuteResponse[] = [];
    const loop = new ExecLoop(handler, (r) => sent.push(r));
    loop.onFrame(frame.credit(3));
    for (let i = 1; i <= 3; i++) loop.onFrame(frame.op(i));
    await loop.close();
    const byId = new Map(outcomes(sent).map((o) => [o.opId, o.status]));
    expect(byId).toEqual(
      new Map([
        [1n, OutcomeStatus.OK],
        [2n, OutcomeStatus.ERROR],
        [3n, OutcomeStatus.OK],
      ]),
    );
    expect(loop.stats().frame.value).toMatchObject({ errorCount: 1n, inFlightCount: 0, queueDepth: 0 });
  });
});

describe("materialize", () => {
  const o = op(7);

  it("makes an unset status OK and fills op id and stamps", () => {
    const out = materialize(o, 10n, 30n, undefined, undefined);
    expect(out).toMatchObject({
      opId: 7n,
      status: OutcomeStatus.OK,
      dispatchTimeUnixNano: 10n,
      firstByteTimeUnixNano: 10n,
      completeTimeUnixNano: 30n,
    });
  });

  it("keeps a status and stamps the handler set", () => {
    const out = materialize(
      o,
      10n,
      30n,
      { status: OutcomeStatus.REJECTED, dispatchTimeUnixNano: 12n, firstByteTimeUnixNano: 20n },
      undefined,
    );
    expect(out).toMatchObject({
      status: OutcomeStatus.REJECTED,
      dispatchTimeUnixNano: 12n,
      firstByteTimeUnixNano: 20n,
    });
  });

  it("caps the first-byte stamp at completion", () => {
    const out = materialize(o, 50n, 40n, { dispatchTimeUnixNano: 50n, completeTimeUnixNano: 40n }, undefined);
    expect(out.firstByteTimeUnixNano).toBe(40n);
  });

  it("maps errors to statuses", () => {
    expect(materialize(o, 1n, 2n, undefined, new Error("x"))).toMatchObject({
      status: OutcomeStatus.ERROR,
      errorMessage: "x",
    });
    expect(materialize(o, 1n, 2n, undefined, new DOMException("gone", "AbortError")).status).toBe(
      OutcomeStatus.CANCELLED,
    );
    expect(materialize(o, 1n, 2n, undefined, new DOMException("late", "TimeoutError")).status).toBe(
      OutcomeStatus.TIMEOUT,
    );
    expect(materialize(o, 1n, 2n, undefined, "a string").errorMessage).toBe("a string");
  });

  it("keeps an OutcomeError's status, class, code and fields", () => {
    const err = new OutcomeError("HTTP 503", {
      errorClass: "http_status",
      nativeCode: 503,
      outcome: { bytesReceived: 12n },
    });
    expect(materialize(o, 1n, 2n, undefined, err)).toMatchObject({
      status: OutcomeStatus.ERROR,
      errorClass: "http_status",
      nativeCode: 503,
      bytesReceived: 12n,
      errorMessage: "HTTP 503",
    });
    const rejected = new OutcomeError("bad payload", { status: OutcomeStatus.REJECTED, errorClass: "payload" });
    expect(materialize(o, 1n, 2n, undefined, rejected).status).toBe(OutcomeStatus.REJECTED);
  });
});

describe("abortDelayMs", () => {
  it("has no timer for no deadline, a monotonic offset or a far deadline", async () => {
    const { abortDelayMs } = await import("../src/clock.js");
    const now = 1_800_000_000_000_000_000n;
    expect(abortDelayMs(0n, now)).toBeUndefined();
    expect(abortDelayMs(5_000_000n, now)).toBeUndefined();
    expect(abortDelayMs(1n << 62n, now)).toBeUndefined();
    expect(abortDelayMs(now + 2_000_000_000n, now)).toBe(3000);
    expect(abortDelayMs(now - 5_000_000_000n, now)).toBe(0);
  });
});
