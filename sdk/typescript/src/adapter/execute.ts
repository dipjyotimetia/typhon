import { create, toBinary } from "@bufbuild/protobuf";
import { abortDelayMs, monoNano, pastDeadline, UNIX_DEADLINE_FLOOR } from "../clock.js";
import {
  type Cancel,
  type ExecuteRequest,
  type ExecuteResponse,
  ExecuteResponseSchema,
  type Operation,
  type Outcome,
  OutcomeSchema,
  OutcomeStatus,
} from "../gen/typhon/adapter/v1/adapter_pb.js";
import { type AdapterHandler, type OperationContext, OutcomeError, type OutcomeInit } from "./handler.js";

/** The abort reason when the host cancels an operation or the stream ends. */
export function cancelledReason(message = "operation cancelled"): DOMException {
  return new DOMException(message, "AbortError");
}

/** The abort reason when an operation's deadline passes. */
export function timeoutReason(message = "operation deadline exceeded"): DOMException {
  return new DOMException(message, "TimeoutError");
}

interface Running {
  controller: AbortController;
}

/**
 * ExecLoop is one Execute stream's state: credits, the queue of operations
 * waiting for a credit, the operations running, and stats. It follows the
 * Go SDK (pkg/adaptersdk) rule for rule, so every SDK reports the same
 * numbers:
 *
 * - The host grants credits; at most that many operations run at once.
 *   Operations without a credit wait in arrival order.
 * - A queued operation whose deadline has passed by the time it gets a
 *   credit is answered TIMEOUT without reaching the handler.
 * - A Cancel aborts running operations and answers queued ones CANCELLED
 *   at once. Those never took a credit, but the host returns one credit for
 *   every outcome, so as many later credits are absorbed (the refund).
 * - Every operation gets exactly one outcome, sent once its handler has
 *   returned.
 */
export class ExecLoop {
  private credits = 0;
  private refund = 0;
  private errors = 0n;
  // Map iterates in insertion order, so it is both the FIFO queue and the
  // index a cancel needs: deleting an entry is O(1).
  private readonly queued = new Map<bigint, Operation>();
  private readonly active = new Map<bigint, Running>();
  private readonly inFlight = new Set<Promise<void>>();
  private closed = false;

  constructor(
    private readonly handler: AdapterHandler,
    private readonly send: (response: ExecuteResponse) => void,
  ) {}

  /** Applies one frame from the host. */
  onFrame(request: ExecuteRequest): void {
    const frame = request.frame;
    switch (frame.case) {
      case "credit":
        this.addCredit(frame.value.opCount);
        break;
      case "cancel":
        this.applyCancel(frame.value);
        break;
      case "operation":
        this.enqueue(frame.value);
        break;
      default:
        break;
    }
  }

  /** The stats frame the stream reports about once a second. */
  stats(): ExecuteResponse {
    return create(ExecuteResponseSchema, {
      frame: {
        case: "stats",
        value: {
          queueDepth: this.queued.size,
          inFlightCount: this.active.size,
          errorCount: this.errors,
        },
      },
    });
  }

  /**
   * Ends the loop: no more operations start. With abort set, running
   * operations are aborted with that reason. Resolves once every running
   * operation has sent its outcome.
   */
  async close(abort?: unknown): Promise<void> {
    this.closed = true;
    if (abort !== undefined) {
      for (const running of this.active.values()) {
        running.controller.abort(abort);
      }
    }
    while (this.inFlight.size > 0) {
      await Promise.allSettled([...this.inFlight]);
    }
  }

  private addCredit(n: number): void {
    const absorbed = Math.min(n, this.refund);
    this.refund -= absorbed;
    this.credits += n - absorbed;
    this.drain();
  }

  private enqueue(op: Operation): void {
    if (this.closed) {
      return;
    }
    this.queued.set(op.opId, op);
    this.drain();
  }

  private drain(): void {
    while (!this.closed && this.credits > 0 && this.queued.size > 0) {
      const next = this.queued.entries().next();
      if (next.done) {
        return;
      }
      const [id, op] = next.value;
      this.queued.delete(id);
      this.credits--;
      const running: Running = { controller: new AbortController() };
      this.active.set(id, running);
      const done = this.run(op, running).finally(() => {
        this.inFlight.delete(done);
      });
      this.inFlight.add(done);
    }
  }

  private async run(op: Operation, running: Running): Promise<void> {
    const dispatched = monoNano();
    let outcome: Outcome;
    if (pastDeadline(op.deadlineUnixNano)) {
      // It waited for a credit past its deadline: answer without running.
      outcome = materialize(op, dispatched, dispatched, undefined, timeoutReason());
    } else {
      const { controller } = running;
      const delay = abortDelayMs(op.deadlineUnixNano);
      const timer = delay === undefined ? undefined : setTimeout(() => controller.abort(timeoutReason()), delay);
      let result: OutcomeInit | undefined;
      let error: unknown;
      try {
        result = await this.handler.execute(op, operationContext(op, controller.signal));
      } catch (err) {
        error = err ?? new Error("execute threw a nullish value");
        // A client library that throws its own error when the signal aborts
        // (not an AbortError) still answers CANCELLED or TIMEOUT, as Go's
        // errors.Is(err, context.Canceled) would.
        if (controller.signal.aborted && !(error instanceof OutcomeError)) {
          error = controller.signal.reason;
        }
      } finally {
        if (timer !== undefined) {
          clearTimeout(timer);
        }
      }
      const now = monoNano();
      // biome-ignore lint/complexity/useMathMinMax: bigint has no Math.max.
      const completed = now > dispatched ? now : dispatched;
      try {
        if (error === undefined && result !== undefined && result !== null && typeof result !== "object") {
          throw new TypeError(`execute returned ${typeof result}, want an outcome object or undefined`);
        }
        outcome = materialize(op, dispatched, completed, result, error);
        // Serialize now: a malformed field (a string status, say) would
        // otherwise fail the whole stream when the outcome is sent.
        toBinary(OutcomeSchema, outcome);
      } catch (err) {
        // A handler bug (a result that is not an outcome) still answers the op.
        outcome = materialize(op, dispatched, completed, undefined, err);
      }
    }
    this.active.delete(op.opId);
    if (outcome.status !== OutcomeStatus.OK) {
      this.errors++;
    }
    this.send(create(ExecuteResponseSchema, { frame: { case: "outcome", value: outcome } }));
  }

  private applyCancel(cancel: Cancel): void {
    const dropped: Operation[] = [];
    const target = cancel.target;
    if (target.case === "opId") {
      if (target.value !== 0n) {
        this.active.get(target.value)?.controller.abort(cancelledReason());
        const op = this.queued.get(target.value);
        if (op !== undefined) {
          this.queued.delete(target.value);
          dropped.push(op);
        }
      }
    } else if (target.case === "upToOpId") {
      const bound = target.value;
      if (bound !== 0n) {
        for (const [id, running] of this.active) {
          if (id <= bound) {
            running.controller.abort(cancelledReason());
          }
        }
        for (const [id, op] of this.queued) {
          if (id <= bound) {
            dropped.push(op);
          }
        }
        for (const op of dropped) {
          this.queued.delete(op.opId);
        }
        // Answer in op_id order, as the queue would have run them.
        dropped.sort((a, b) => (a.opId < b.opId ? -1 : a.opId > b.opId ? 1 : 0));
      }
    }
    this.refund += dropped.length;
    for (const op of dropped) {
      const now = monoNano();
      this.errors++;
      this.send(
        create(ExecuteResponseSchema, {
          frame: { case: "outcome", value: materialize(op, now, now, undefined, cancelledReason()) },
        }),
      );
    }
  }
}

function operationContext(op: Operation, signal: AbortSignal): OperationContext {
  let parsed: { value: unknown } | undefined;
  const deadline =
    op.deadlineUnixNano >= UNIX_DEADLINE_FLOOR ? new Date(Number(op.deadlineUnixNano / 1_000_000n)) : undefined;
  return {
    signal,
    deadline,
    json<T>(): T {
      if (parsed === undefined) {
        parsed = { value: JSON.parse(new TextDecoder().decode(op.payload)) };
      }
      return parsed.value as T;
    },
  };
}

function errorName(err: unknown): string {
  return typeof err === "object" && err !== null && "name" in err ? String((err as { name: unknown }).name) : "";
}

function errorMessage(err: unknown): string {
  if (err instanceof Error || err instanceof DOMException) {
    return err.message;
  }
  return String(err);
}

/**
 * Turns a handler's result into the outcome sent to the host, as the Go
 * SDK does:
 *
 * - An error named AbortError becomes CANCELLED and TimeoutError becomes
 *   TIMEOUT, whatever else it carries.
 * - An {@link OutcomeError} keeps its status (ERROR by default), class and
 *   code. Any other error becomes ERROR with its message.
 * - A result with its status left UNSPECIFIED becomes OK; returning
 *   nothing is OK too. The wire always carries an explicit status.
 * - op_id and unset dispatch, first-byte and complete stamps are filled in.
 */
export function materialize(
  op: Operation,
  dispatched: bigint,
  completed: bigint,
  result: OutcomeInit | undefined,
  error: unknown,
): Outcome {
  let out: Outcome;
  if (error === undefined) {
    out = create(OutcomeSchema, result ?? {});
    if (out.status === OutcomeStatus.UNSPECIFIED) {
      out.status = OutcomeStatus.OK;
    }
  } else {
    const name = errorName(error);
    if (error instanceof OutcomeError) {
      out = create(OutcomeSchema, error.outcome ?? {});
      out.status = error.status === OutcomeStatus.UNSPECIFIED ? OutcomeStatus.ERROR : error.status;
      if (error.errorClass !== "") {
        out.errorClass = error.errorClass;
      }
      if (error.nativeCode !== 0) {
        out.nativeCode = error.nativeCode;
      }
    } else {
      out = create(OutcomeSchema, {});
      out.status = OutcomeStatus.ERROR;
    }
    if (name === "AbortError") {
      out.status = OutcomeStatus.CANCELLED;
    } else if (name === "TimeoutError") {
      out.status = OutcomeStatus.TIMEOUT;
    }
    if (out.errorMessage === "") {
      out.errorMessage = errorMessage(error);
    }
  }
  if (out.opId === 0n) {
    out.opId = op.opId;
  }
  if (out.dispatchTimeUnixNano === 0n) {
    out.dispatchTimeUnixNano = dispatched;
  }
  if (out.completeTimeUnixNano === 0n) {
    out.completeTimeUnixNano = completed;
  }
  if (out.firstByteTimeUnixNano === 0n) {
    let first = out.dispatchTimeUnixNano;
    if (out.completeTimeUnixNano !== 0n && (first === 0n || first > out.completeTimeUnixNano)) {
      first = out.completeTimeUnixNano;
    }
    out.firstByteTimeUnixNano = first;
  }
  return out;
}
