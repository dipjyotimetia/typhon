import type { MessageInitShape } from "@bufbuild/protobuf";
import type {
  AdapterDescriptorSchema,
  Operation,
  OutcomeSchema,
  PrepareRequest,
  SessionOpen,
  ShutdownRequest,
  SubscribeRequest,
  ValidateRequest,
} from "../gen/typhon/adapter/v1/adapter_pb.js";
import { OutcomeStatus } from "../gen/typhon/adapter/v1/adapter_pb.js";

/** An adapter descriptor as a plain object; see {@link AdapterHandler.describe}. */
export type AdapterDescriptorInit = MessageInitShape<typeof AdapterDescriptorSchema>;

/** An outcome as a plain object; every field is optional. */
export type OutcomeInit = MessageInitShape<typeof OutcomeSchema>;

/** What a handler's execute runs with besides the operation. */
export interface OperationContext {
  /**
   * Aborted when the host cancels the operation, when the operation's
   * deadline plus {@link DEADLINE_GRACE_MS} passes, or when the stream or
   * the server ends. Pass it to every call that can wait (fetch, a client
   * SDK's abortSignal): the SDK sends the outcome only once execute has
   * returned, so a handler that ignores it keeps its credit until the work
   * ends. Its `reason` is a DOMException named "AbortError" (cancelled) or
   * "TimeoutError" (deadline).
   */
  readonly signal: AbortSignal;
  /** The deadline as a Date, or undefined when the operation has none. */
  readonly deadline: Date | undefined;
  /** The operation's payload parsed as JSON (the built-in plan compiler sends JSON). */
  json<T = unknown>(): T;
}

/** One event from a subscription. receiveTimeUnixNano defaults to {@link monoNano}. */
export interface SubscribeEvent {
  payload: Uint8Array | string;
  receiveTimeUnixNano?: bigint;
}

/**
 * An adapter: one operation at a time. The SDK owns the Execute stream,
 * credits, cancellation, deadlines, stats and sessions; a handler never
 * sees stream framing.
 *
 * Only {@link describe} and {@link execute} are required.
 */
export interface AdapterHandler {
  /**
   * What the adapter supports. contract_version may be left empty: the SDK
   * fills in {@link CONTRACT_VERSION}. The reserved kind "step" is refused.
   */
  describe(): AdapterDescriptorInit | Promise<AdapterDescriptorInit>;

  /**
   * Dry-runs kinds and a sample payload; return one string per problem.
   * Without it the SDK refuses the reserved kind "step" and kinds that
   * describe does not list.
   */
  validate?(request: ValidateRequest): string[] | Promise<string[]>;

  /**
   * One-time setup, the only call that carries secrets. Throw to refuse
   * the configuration: the host gets FAILED_PRECONDITION with the error's
   * message (a ConnectError is sent with its own code). The host calls it
   * again after a sidecar restart.
   */
  prepare?(request: PrepareRequest): void | Promise<void>;

  /**
   * Runs one operation. Return the outcome's fields; anything left unset is
   * filled in: op_id, timestamps, and a status of OK. Throw to fail it:
   * an {@link OutcomeError} keeps its status and error class, an error
   * named "AbortError" becomes CANCELLED, "TimeoutError" becomes TIMEOUT,
   * and any other error becomes ERROR with the error's message.
   */
  execute(operation: Operation, context: OperationContext): OutcomeInit | undefined | Promise<OutcomeInit | undefined>;

  /** Opens a session. Throw to answer SessionFailed. Without it every open is ready. */
  openSession?(open: SessionOpen): void | Promise<void>;

  /** Closes a session. */
  closeSession?(sessionKey: string): void | Promise<void>;

  /**
   * Streams events for a Subscribe-shaped kind until the signal aborts
   * (host cancel or the request's deadline). Without it Subscribe answers
   * UNIMPLEMENTED.
   */
  subscribe?(request: SubscribeRequest, signal: AbortSignal): AsyncIterable<SubscribeEvent>;

  /** Tears the adapter down. The SDK calls it at most once. */
  shutdown?(request: ShutdownRequest): void | Promise<void>;
}

/**
 * Fails an operation with a chosen status and error class. Throw it from
 * {@link AdapterHandler.execute}.
 *
 * @example
 * throw new OutcomeError("HTTP 503", { errorClass: "http_status", nativeCode: 503 });
 */
export class OutcomeError extends Error {
  /** The outcome's status; ERROR by default. */
  readonly status: OutcomeStatus;
  /** A short, stable failure class for grouping, such as timeout or http_status. */
  readonly errorClass: string;
  /** The protocol's own code, such as an HTTP status; 0 when none. */
  readonly nativeCode: number;
  /** Other outcome fields to report with the failure (phases, bytes, captures). */
  readonly outcome: OutcomeInit | undefined;

  constructor(
    message: string,
    options: {
      status?: OutcomeStatus;
      errorClass?: string;
      nativeCode?: number;
      outcome?: OutcomeInit;
      cause?: unknown;
    } = {},
  ) {
    super(message, { cause: options.cause });
    this.name = "OutcomeError";
    this.status = options.status ?? OutcomeStatus.ERROR;
    this.errorClass = options.errorClass ?? "";
    this.nativeCode = options.nativeCode ?? 0;
    this.outcome = options.outcome;
  }
}
