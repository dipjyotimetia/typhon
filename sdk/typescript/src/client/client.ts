import type { MessageInitShape } from "@bufbuild/protobuf";
import { type Client, Code, ConnectError, createClient, type Interceptor, type Transport } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-node";
import {
  type CreateRunRequestSchema,
  type CreateRunResponse,
  RunAdminService,
  type RunSummary,
} from "../gen/typhon/worker/v1/run_admin_pb.js";
import { RunPhase, type RunStatus } from "../gen/typhon/worker/v1/run_status_pb.js";
import { WorkerControlService } from "../gen/typhon/worker/v1/worker_control_pb.js";
import { type DurationInput, durationNanos, toDuration } from "./duration.js";
import { RunRequest } from "./run-request.js";

/** TLS settings for a controller served over HTTPS. */
export interface TlsOptions {
  /** PEM CA that signs the controller's certificate (default: the system roots). */
  ca?: string | Buffer;
  /** PEM client certificate, for mutual TLS. */
  cert?: string | Buffer;
  /** PEM client key, for mutual TLS. */
  key?: string | Buffer;
  /** The name the controller's certificate must carry, when it differs from the host. */
  serverName?: string;
}

/** Options for {@link TyphonClient}. */
export interface TyphonClientOptions {
  /**
   * The controller: a URL (http://host:port, https://host:port) or
   * host:port, which gets http:// (or https:// when tls is set). Default
   * http://127.0.0.1:9090. Ignored when transport is set.
   */
  controller?: string;
  /**
   * The bearer token: the controller's admin token (role operator), or a
   * run's own viewer or operator token for calls on that run.
   */
  token?: string;
  /** Dial over TLS. Implied by an https:// controller URL. */
  tls?: boolean | TlsOptions;
  /** A Connect transport of your own (a proxy, a test). The token is still sent on every call. This module runs on Node.js only. */
  transport?: Transport;
  /** Interceptors for the transport this client creates (not used with transport). */
  interceptors?: Interceptor[];
  /** Default timeout of a unary call. Default 30s. */
  timeout?: DurationInput;
}

/** A run's verdict, from its summary's exit code. */
export type Verdict = "pass" | "fail" | "invalid" | "error";

/** Maps a finished run's exit code to its verdict: 0 pass, 1 an objective failed, 2 invalid, 3 tool or config error. */
export function verdictOf(exitCode: number): Verdict {
  switch (exitCode) {
    case 0:
      return "pass";
    case 1:
      return "fail";
    case 2:
      return "invalid";
    default:
      return "error";
  }
}

/** The lowercase phase name the typhon CLI prints, such as "running". */
export function phaseName(phase: RunPhase): string {
  const name = RunPhase[phase];
  return name === undefined ? `unknown(${phase})` : name.toLowerCase();
}

/** Thrown by {@link TyphonClient.waitForRun} for a run that ended with no verdict. */
export class RunEndedError extends Error {
  constructor(readonly run: RunSummary) {
    super(
      `run ${run.runId} ended in phase ${phaseName(run.phase)} without a verdict${run.errorMessage ? `: ${run.errorMessage}` : ""}`,
    );
    this.name = "RunEndedError";
  }
}

/**
 * A client for a multi-run controller (`typhon controller serve`): submit,
 * list, inspect, watch and cancel runs. It speaks the Connect protocol, so
 * it works against a plaintext controller (HTTP/1.1) and an HTTPS one.
 *
 * @example
 * const typhon = new TyphonClient({ controller: "http://127.0.0.1:9090", token: process.env.TYPHON_ADMIN_TOKEN });
 * const run = await typhon.createRun((await RunRequest.fromFiles(["plans/checkout.yaml"])).workers(2));
 * // start two workers with run.joinToken, then:
 * const done = await typhon.withToken(run.operatorToken).waitForRun(run.runId);
 * console.log(verdictOf(done.exitCode ?? 3));
 */
export class TyphonClient {
  /** The generated RunAdminService client, for calls this class does not wrap. */
  readonly admin: Client<typeof RunAdminService>;
  /** The generated WorkerControlService client (WatchRun). */
  readonly control: Client<typeof WorkerControlService>;
  private readonly options: TyphonClientOptions;
  private readonly timeoutMs: number;

  constructor(options: TyphonClientOptions = {}) {
    this.options = options;
    this.timeoutMs = Number(durationNanos(options.timeout ?? "30s") / 1_000_000n);
    const transport = options.transport ?? nodeTransport(options);
    this.admin = createClient(RunAdminService, transport);
    this.control = createClient(WorkerControlService, transport);
  }

  /** The same client with another bearer token, such as a run's operator token. */
  withToken(token: string): TyphonClient {
    return new TyphonClient({ ...this.options, token });
  }

  /**
   * Submits a run. Pass a {@link RunRequest}, or a CreateRunRequest as a
   * plain object. A controller that queues runs may answer phase QUEUED.
   * Throws ConnectError: ResourceExhausted when there is no capacity,
   * AlreadyExists for a run id in progress, InvalidArgument for a bad plan.
   */
  async createRun(
    request: RunRequest | MessageInitShape<typeof CreateRunRequestSchema>,
    callOptions: CallOptions = {},
  ): Promise<CreateRunResponse> {
    const message = request instanceof RunRequest ? request.build() : request;
    return this.admin.createRun(message, this.call(callOptions));
  }

  /** One run's summary. NotFound for an unknown run. */
  async getRun(runId: string, callOptions: CallOptions = {}): Promise<RunSummary> {
    const response = await this.admin.getRun({ runId }, this.call(callOptions));
    if (response.run === undefined) {
      throw new ConnectError(`run ${runId}: empty answer`, Code.Internal);
    }
    return response.run;
  }

  /** Cancels a run and returns its summary as it stands once the cancel was requested. */
  async cancelRun(runId: string, callOptions: CallOptions = {}): Promise<RunSummary> {
    const response = await this.admin.cancelRun({ runId }, this.call(callOptions));
    if (response.run === undefined) {
      throw new ConnectError(`run ${runId}: empty answer`, Code.Internal);
    }
    return response.run;
  }

  /**
   * Every run the controller holds, newest first, following the pages.
   * pageSize is the page size asked for (the controller's default is 100).
   */
  async *listRuns(options: CallOptions & { pageSize?: number } = {}): AsyncIterable<RunSummary> {
    let pageToken = "";
    do {
      const page = await this.admin.listRuns({ pageSize: options.pageSize ?? 0, pageToken }, this.call(options));
      yield* page.runs;
      pageToken = page.nextPageToken;
    } while (pageToken !== "");
  }

  /**
   * Streams a run's status as it changes, at most once per interval
   * (default 1s; the controller raises anything under 50ms). An empty runId
   * watches the run the token names.
   */
  async *watchRun(
    runId = "",
    options: { interval?: DurationInput; signal?: AbortSignal } = {},
  ): AsyncIterable<RunStatus> {
    const interval = options.interval === undefined ? undefined : toDuration(options.interval);
    for await (const response of this.control.watchRun(
      { runId, interval },
      { signal: options.signal, headers: this.headers() },
    )) {
      if (response.status !== undefined) {
        yield response.status;
      }
    }
  }

  /**
   * Polls a run until it has finished (its finish time is set) and returns
   * its summary. Throws {@link RunEndedError} when it finished without a
   * verdict (no exit code), such as a run cancelled while queued.
   */
  async waitForRun(
    runId: string,
    options: { pollInterval?: DurationInput; signal?: AbortSignal; onUpdate?: (run: RunSummary) => void } = {},
  ): Promise<RunSummary> {
    const pollMs = Number(durationNanos(options.pollInterval ?? "1s") / 1_000_000n);
    for (;;) {
      const run = await this.getRun(runId, { signal: options.signal });
      options.onUpdate?.(run);
      if (run.finishTime !== undefined) {
        if (run.exitCode === undefined) {
          throw new RunEndedError(run);
        }
        return run;
      }
      await sleep(pollMs, options.signal);
    }
  }

  private call(options: CallOptions): { signal?: AbortSignal; timeoutMs: number; headers: Record<string, string> } {
    return {
      signal: options.signal,
      timeoutMs: options.timeout === undefined ? this.timeoutMs : Number(durationNanos(options.timeout) / 1_000_000n),
      headers: this.headers(),
    };
  }

  private headers(): Record<string, string> {
    const token = this.options.token;
    return token === undefined || token === "" ? {} : { Authorization: `Bearer ${token}` };
  }
}

/** Per-call options. */
export interface CallOptions {
  /** Aborts the call. */
  signal?: AbortSignal;
  /** Overrides the client's unary timeout. */
  timeout?: DurationInput;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/** The controller's base URL, as the typhon CLI turns --controller into one. */
export function controllerUrl(address: string, tls: boolean): string {
  let addr = address;
  for (const prefix of ["passthrough:///", "dns:///", "dns:"]) {
    if (addr.startsWith(prefix)) {
      addr = addr.slice(prefix.length);
    }
  }
  if (addr.startsWith("http://") || addr.startsWith("https://")) {
    if (tls && addr.startsWith("http://")) {
      throw new Error(`controller ${addr} is http:// but TLS is configured; use https:// (or drop the TLS options)`);
    }
    return addr.replace(/\/+$/, "");
  }
  return `${tls ? "https" : "http"}://${addr}`;
}

function nodeTransport(options: TyphonClientOptions): Transport {
  const tlsOptions = typeof options.tls === "object" ? options.tls : undefined;
  const tlsOn = options.tls !== undefined && options.tls !== false;
  const baseUrl = controllerUrl(options.controller ?? "127.0.0.1:9090", tlsOn);
  const https = baseUrl.startsWith("https://");
  const interceptors = options.interceptors ?? [];
  if (!https) {
    // A plaintext controller serves HTTP/1.1 and h2c; the Connect protocol
    // needs no HTTP/2 for unary calls and server streams.
    return createConnectTransport({ baseUrl, httpVersion: "1.1", interceptors });
  }
  return createConnectTransport({
    baseUrl,
    httpVersion: "2",
    interceptors,
    nodeOptions: {
      ca: tlsOptions?.ca,
      cert: tlsOptions?.cert,
      key: tlsOptions?.key,
      servername: tlsOptions?.serverName,
    },
  });
}
