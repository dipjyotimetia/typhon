import { mkdtempSync } from "node:fs";
import * as net from "node:net";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError, createClient } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { afterEach, describe, expect, it } from "vitest";
import { AdapterBuilder, encodeJson } from "../src/adapter/builder.js";
import { checkDescriptor, serve, socketFromArgs } from "../src/adapter/server.js";
import {
  AdapterService,
  type ExecuteRequest,
  ExecuteRequestSchema,
  type ManageSessionsRequest,
  ManageSessionsRequestSchema,
  OperationSchema,
  OutcomeStatus,
} from "../src/gen/typhon/adapter/v1/adapter_pb.js";
import { CONTRACT_VERSION } from "../src/version.js";

const stops: AbortController[] = [];
afterEach(async () => {
  for (const s of stops.splice(0)) s.abort();
});

async function start(handler = echo()) {
  const socket = path.join(mkdtempSync(path.join(tmpdir(), "typhon-sdk-")), "a.sock");
  const stop = new AbortController();
  stops.push(stop);
  let listening: () => void = () => {};
  const ready = new Promise<void>((r) => {
    listening = r;
  });
  const served = serve(handler, {
    socket,
    signal: stop.signal,
    handleSignals: false,
    statsIntervalMs: 50,
    onListening: () => listening(),
  });
  await ready;
  const transport = createGrpcTransport({
    baseUrl: "http://localhost",
    nodeOptions: { createConnection: () => net.connect(socket) },
  });
  return { client: createClient(AdapterService, transport), stop, served };
}

function echo() {
  return new AdapterBuilder("echo-ts")
    .kind("echo", async (op, ctx) => {
      if (new TextDecoder().decode(op.payload) === "slow") {
        await new Promise((resolve, reject) => {
          const t = setTimeout(resolve, 5000);
          ctx.signal.addEventListener("abort", () => {
            clearTimeout(t);
            reject(ctx.signal.reason);
          });
        });
      }
      return { capturesJson: encodeJson({ echo: Buffer.from(op.payload).toString("base64") }) };
    })
    .prepare(({ config }) => {
      if (config.fail === "1") throw new Error("not ready: fail=1");
    })
    .build();
}

async function* frames(list: ExecuteRequest[], hold: Promise<void>) {
  yield* list;
  await hold;
}

describe("serve", () => {
  it("describes, validates and prepares", async () => {
    const { client } = await start();
    const d = await client.describe({});
    expect(d.adapter?.name).toBe("echo-ts");
    expect(d.adapter?.contractVersion).toBe(CONTRACT_VERSION);
    expect((await client.validate({ kinds: [{ name: "step" }, { name: "echo" }, { name: "nope" }] })).problems).toEqual(
      ['kind "step" is reserved for the engine\'s own drivers', 'unknown kind "nope"'],
    );
    await client.prepare({ config: { ready: "1" } });
    const err = await client.prepare({ config: { fail: "1" } }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ConnectError);
    expect((err as ConnectError).code).toBe(Code.FailedPrecondition);
    expect((err as ConnectError).rawMessage).toBe("not ready: fail=1");
  });

  it("executes with credits, cancels, stats, and ends when the host closes", async () => {
    const { client } = await start();
    let release: () => void = () => {};
    const hold = new Promise<void>((r) => {
      release = r;
    });
    const ops = [
      create(ExecuteRequestSchema, { frame: { case: "credit", value: { opCount: 2 } } }),
      create(ExecuteRequestSchema, {
        frame: { case: "operation", value: { opId: 1n, kind: "echo", payload: new TextEncoder().encode("hi") } },
      }),
      create(ExecuteRequestSchema, {
        frame: { case: "operation", value: { opId: 2n, kind: "echo", payload: new TextEncoder().encode("slow") } },
      }),
      create(ExecuteRequestSchema, { frame: { case: "operation", value: { opId: 3n, kind: "nope" } } }),
      create(ExecuteRequestSchema, { frame: { case: "cancel", value: { target: { case: "opId", value: 2n } } } }),
      create(ExecuteRequestSchema, { frame: { case: "credit", value: { opCount: 1 } } }),
    ];
    const seen = new Map<bigint, OutcomeStatus>();
    let stats = 0;
    for await (const r of client.execute(frames(ops, hold))) {
      if (r.frame.case === "outcome") {
        seen.set(r.frame.value.opId, r.frame.value.status);
        if (r.frame.value.opId === 1n) {
          expect(JSON.parse(new TextDecoder().decode(r.frame.value.capturesJson))).toEqual({ echo: "aGk=" });
        }
      } else if (r.frame.case === "stats") {
        stats++;
      }
      if (seen.size === 3 && stats > 0) release();
    }
    expect(seen).toEqual(
      new Map([
        [1n, OutcomeStatus.OK],
        [2n, OutcomeStatus.CANCELLED],
        [3n, OutcomeStatus.REJECTED],
      ]),
    );
  });

  it("answers session opens, pings and ends the stream on close", async () => {
    const { client } = await start();
    async function* cmds(): AsyncIterable<ManageSessionsRequest> {
      yield create(ManageSessionsRequestSchema, { command: { case: "open", value: { sessionKey: "s1" } } });
      yield create(ManageSessionsRequestSchema, { command: { case: "ping", value: { sendTimeUnixNano: 42n } } });
      yield create(ManageSessionsRequestSchema, { command: { case: "close", value: { sessionKey: "s1" } } });
    }
    const events = [];
    for await (const e of client.manageSessions(cmds())) events.push(e.event);
    expect(events).toEqual([
      { case: "ready", value: expect.objectContaining({ sessionKey: "s1" }) },
      { case: "pong", value: expect.objectContaining({ pingSendTimeUnixNano: 42n }) },
    ]);
  });

  it("answers Subscribe UNIMPLEMENTED without a subscribe function", async () => {
    const { client } = await start();
    const err = await (async () => {
      for await (const _ of client.subscribe({ subscriptionId: 1n })) {
        // none
      }
    })().catch((e: unknown) => e);
    expect((err as ConnectError).code).toBe(Code.Unimplemented);
  });

  it("calls shutdown once, whether the host asks or serve stops", async () => {
    let calls = 0;
    const handler = new AdapterBuilder("s")
      .kind("x", () => undefined)
      .shutdown(() => {
        calls++;
      })
      .build();
    const { client, stop, served } = await start(handler);
    await client.shutdown({ reason: "done" });
    stop.abort();
    await served;
    expect(calls).toBe(1);
  });

  it("ends open Execute streams UNAVAILABLE when stopping", async () => {
    const { client, stop, served } = await start();
    const never = new Promise<void>(() => {});
    const ops = [
      create(ExecuteRequestSchema, { frame: { case: "credit", value: { opCount: 1 } } }),
      create(ExecuteRequestSchema, {
        frame: { case: "operation", value: { opId: 1n, kind: "echo", payload: new TextEncoder().encode("slow") } },
      }),
    ];
    const statuses: OutcomeStatus[] = [];
    const result = (async () => {
      for await (const r of client.execute(frames(ops, never))) {
        if (r.frame.case === "outcome") statuses.push(r.frame.value.status);
        if (r.frame.case === "stats") stop.abort();
      }
    })().catch((e: unknown) => e);
    const err = await result;
    await served;
    expect(statuses).toEqual([OutcomeStatus.CANCELLED]);
    expect((err as ConnectError).code).toBe(Code.Unavailable);
  });
});

describe("socketFromArgs", () => {
  it("reads the forms the engine and people use", () => {
    expect(socketFromArgs(["-socket", "/a"])).toBe("/a");
    expect(socketFromArgs(["--socket", "/b"])).toBe("/b");
    expect(socketFromArgs(["x", "-socket=/c"])).toBe("/c");
    expect(socketFromArgs(["--socket=/d"])).toBe("/d");
    expect(socketFromArgs(["--other"])).toBeUndefined();
  });
});

describe("checkDescriptor", () => {
  it("refuses what the host would refuse", () => {
    expect(() => checkDescriptor({ name: "x", kinds: [{ name: "step" }] })).toThrow(/reserved/);
    expect(() => checkDescriptor({ name: "x", kinds: [] })).toThrow(/no kinds/);
    expect(() => checkDescriptor({ name: "x", contractVersion: "2.0.0", kinds: [{ name: "a" }] })).toThrow(/1\.x/);
    expect(() => checkDescriptor({ name: "x", kinds: [{ name: "a" }, { name: "a" }] })).toThrow(/twice/);
    expect(checkDescriptor({ name: "x", kinds: [{ name: "a" }] }).contractVersion).toBe(CONTRACT_VERSION);
  });
});

describe("AdapterBuilder", () => {
  it("answers an unknown kind REJECTED with class unknown_kind", async () => {
    const h = new AdapterBuilder("a").kind("x", () => ({})).build();
    await expect((async () => h.execute(create(OperationSchema, { kind: "y" }), {} as never))()).rejects.toMatchObject({
      status: OutcomeStatus.REJECTED,
      errorClass: "unknown_kind",
    });
  });

  it("refuses the reserved kind and duplicates", () => {
    expect(() => new AdapterBuilder("a").kind("step", () => ({}))).toThrow();
    expect(() => new AdapterBuilder("a").kind("x", () => ({})).kind("x", () => ({}))).toThrow(/already/);
    expect(() => new AdapterBuilder("a").build()).toThrow(/no kinds/);
  });
});
