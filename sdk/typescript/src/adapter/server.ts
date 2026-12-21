import { lstatSync, rmSync } from "node:fs";
import * as http2 from "node:http2";
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError, type ConnectRouter, type HandlerContext, type ServiceImpl } from "@connectrpc/connect";
import { connectNodeAdapter } from "@connectrpc/connect-node";
import { monoNano, UNIX_DEADLINE_FLOOR, unixNano } from "../clock.js";
import {
  type AdapterDescriptor,
  AdapterDescriptorSchema,
  AdapterService,
  type ExecuteRequest,
  type ExecuteResponse,
  type ManageSessionsRequest,
  type ManageSessionsResponse,
  ManageSessionsResponseSchema,
  type ShutdownRequest,
  ShutdownRequestSchema,
  type SubscribeRequest,
  type SubscribeResponse,
  SubscribeResponseSchema,
} from "../gen/typhon/adapter/v1/adapter_pb.js";
import { CONTRACT_VERSION } from "../version.js";
import { cancelledReason, ExecLoop } from "./execute.js";
import type { AdapterDescriptorInit, AdapterHandler } from "./handler.js";
import { AsyncQueue } from "./queue.js";

/** The kind name reserved for the engine's own drivers (ADR-008). */
export const RESERVED_KIND = "step";

/** Options for {@link createAdapterRoutes}. */
export interface AdapterRoutesOptions {
  /** Ends every open Execute stream with UNAVAILABLE and aborts its operations. */
  signal?: AbortSignal;
  /** How often an Execute stream reports AdapterStats, in milliseconds. Default 1000. */
  statsIntervalMs?: number;
}

/** Options for {@link serve}. */
export interface ServeOptions extends AdapterRoutesOptions {
  /**
   * The Unix socket to serve on. Default: the `-socket <path>` (or
   * `--socket`) argument the engine passes when it starts the adapter.
   */
  socket?: string;
  /** Stop on SIGINT and SIGTERM. Default true. */
  handleSignals?: boolean;
  /** How long calls in flight may take to finish once stopping, in milliseconds. Default 5000. */
  shutdownGraceMs?: number;
  /** Called once the server is listening. */
  onListening?: (socket: string) => void;
}

/**
 * The socket path from command-line arguments: `-socket <path>`,
 * `--socket <path>`, `-socket=<path>` or `--socket=<path>`. The engine
 * passes `-socket <path>` when it starts a sidecar.
 */
export function socketFromArgs(argv: readonly string[] = process.argv.slice(2)): string | undefined {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i] as string;
    if (arg === "-socket" || arg === "--socket") {
      return argv[i + 1];
    }
    for (const prefix of ["-socket=", "--socket="]) {
      if (arg.startsWith(prefix)) {
        return arg.slice(prefix.length);
      }
    }
  }
  return undefined;
}

/**
 * Checks a descriptor and fills in the contract version. Throws when it
 * cannot be served: no name, no kinds, a duplicate kind, the reserved kind
 * "step", or a contract major version other than 1.
 */
export function checkDescriptor(init: AdapterDescriptorInit): AdapterDescriptor {
  const d = create(AdapterDescriptorSchema, init);
  if (d.contractVersion === "") {
    d.contractVersion = CONTRACT_VERSION;
  }
  const problems: string[] = [];
  if (d.name === "") {
    problems.push("the adapter has no name");
  }
  if (d.contractVersion.split(".")[0] !== CONTRACT_VERSION.split(".")[0]) {
    problems.push(`contract_version ${d.contractVersion} is not ${CONTRACT_VERSION.split(".")[0]}.x`);
  }
  if (d.kinds.length === 0) {
    problems.push("the adapter offers no kinds");
  }
  const seen = new Set<string>();
  for (const k of d.kinds) {
    if (k.name === "") {
      problems.push("a kind has no name");
    } else if (k.name === RESERVED_KIND) {
      problems.push(`kind "${RESERVED_KIND}" is reserved for the engine's own drivers`);
    } else if (seen.has(k.name)) {
      problems.push(`kind "${k.name}" is listed twice`);
    }
    seen.add(k.name);
  }
  if (problems.length > 0) {
    throw new Error(`invalid adapter descriptor: ${problems.join("; ")}`);
  }
  return d;
}

/**
 * Registers `handler` as a typhon.adapter.v1 AdapterService on a Connect
 * router, for a program that runs its own HTTP/2 server. The router must
 * serve the gRPC protocol over HTTP/2: that is what the engine speaks.
 * {@link serve} is this plus the server.
 */
export function createAdapterRoutes(
  handler: AdapterHandler,
  options: AdapterRoutesOptions = {},
): (router: ConnectRouter) => void {
  const impl = adapterService(handler, options);
  return (router) => {
    router.service(AdapterService, impl);
  };
}

type ShutdownOnce = (request: ShutdownRequest) => Promise<void>;

function onceShutdown(handler: AdapterHandler): ShutdownOnce {
  let done: Promise<void> | undefined;
  return (request) => {
    done ??= Promise.resolve().then(() => handler.shutdown?.(request));
    return done;
  };
}

const shutdownHooks = new WeakMap<AdapterHandler, ShutdownOnce>();

function shutdownFor(handler: AdapterHandler): ShutdownOnce {
  let s = shutdownHooks.get(handler);
  if (s === undefined) {
    s = onceShutdown(handler);
    shutdownHooks.set(handler, s);
  }
  return s;
}

function adapterService(handler: AdapterHandler, options: AdapterRoutesOptions): ServiceImpl<typeof AdapterService> {
  const statsIntervalMs = options.statsIntervalMs ?? 1000;
  const life = options.signal;
  const shutdown = shutdownFor(handler);

  return {
    async describe() {
      return { adapter: checkDescriptor(await handler.describe()) };
    },

    async validate(request) {
      if (handler.validate !== undefined) {
        return { problems: await handler.validate(request) };
      }
      const offered = new Set(checkDescriptor(await handler.describe()).kinds.map((k) => k.name));
      const problems: string[] = [];
      for (const k of request.kinds) {
        if (k.name === RESERVED_KIND) {
          problems.push(`kind "${RESERVED_KIND}" is reserved for the engine's own drivers`);
        } else if (!offered.has(k.name)) {
          problems.push(`unknown kind "${k.name}"`);
        }
      }
      return { problems };
    },

    async prepare(request) {
      try {
        await handler.prepare?.(request);
      } catch (err) {
        if (err instanceof ConnectError) {
          throw err;
        }
        throw new ConnectError(err instanceof Error ? err.message : String(err), Code.FailedPrecondition);
      }
      return {};
    },

    async *manageSessions(requests: AsyncIterable<ManageSessionsRequest>): AsyncIterable<ManageSessionsResponse> {
      for await (const request of requests) {
        const command = request.command;
        if (command.case === "open") {
          const key = command.value.sessionKey;
          try {
            await handler.openSession?.(command.value);
            yield create(ManageSessionsResponseSchema, { event: { case: "ready", value: { sessionKey: key } } });
          } catch (err) {
            yield create(ManageSessionsResponseSchema, {
              event: {
                case: "failed",
                value: {
                  sessionKey: key,
                  errorClass: sessionErrorClass(err),
                  errorMessage: err instanceof Error ? err.message : String(err),
                },
              },
            });
          }
        } else if (command.case === "ping") {
          yield create(ManageSessionsResponseSchema, {
            event: { case: "pong", value: { pingSendTimeUnixNano: command.value.sendTimeUnixNano } },
          });
        } else if (command.case === "close") {
          // As the Go SDK: closing a session ends this stream.
          await handler.closeSession?.(command.value.sessionKey);
          return;
        }
      }
    },

    execute(requests: AsyncIterable<ExecuteRequest>, ctx: HandlerContext): AsyncIterable<ExecuteResponse> {
      return executeStream(handler, requests, ctx, statsIntervalMs, life);
    },

    async *subscribe(request: SubscribeRequest, ctx: HandlerContext): AsyncIterable<SubscribeResponse> {
      if (handler.subscribe === undefined) {
        throw new ConnectError("subscribe is not implemented", Code.Unimplemented);
      }
      const signals = [ctx.signal];
      if (life !== undefined) {
        signals.push(life);
      }
      if (request.deadlineUnixNano >= UNIX_DEADLINE_FLOOR) {
        const ms = Number((request.deadlineUnixNano - unixNano()) / 1_000_000n);
        if (ms < 2 ** 31 - 1) {
          signals.push(AbortSignal.timeout(Math.max(0, ms)));
        }
      }
      const signal = AbortSignal.any(signals);
      try {
        for await (const event of handler.subscribe(request, signal)) {
          if (signal.aborted) {
            break;
          }
          yield create(SubscribeResponseSchema, {
            subscriptionId: request.subscriptionId,
            payload: typeof event.payload === "string" ? new TextEncoder().encode(event.payload) : event.payload,
            receiveTimeUnixNano: event.receiveTimeUnixNano ?? monoNano(),
          });
        }
      } catch (err) {
        // The deadline or a host cancel ends the stream; that is not an error.
        if (!signal.aborted) {
          throw err;
        }
      }
    },

    async shutdown(request) {
      await shutdown(request);
      return {};
    },
  };
}

function sessionErrorClass(err: unknown): string {
  if (typeof err === "object" && err !== null && "errorClass" in err) {
    const c = (err as { errorClass: unknown }).errorClass;
    if (typeof c === "string" && c !== "") {
      return c;
    }
  }
  return "session";
}

async function* executeStream(
  handler: AdapterHandler,
  requests: AsyncIterable<ExecuteRequest>,
  ctx: HandlerContext,
  statsIntervalMs: number,
  life: AbortSignal | undefined,
): AsyncIterable<ExecuteResponse> {
  const out = new AsyncQueue<ExecuteResponse>();
  const loop = new ExecLoop(handler, (response) => out.push(response));
  const stats = setInterval(() => out.push(loop.stats()), statsIntervalMs);
  let stopping = false;

  const onLife = (): void => {
    // The server is stopping: end the stream and cancel its operations
    // rather than wait for the host to close it.
    stopping = true;
    void loop.close(cancelledReason("adapter is shutting down")).then(() => {
      out.fail(new ConnectError("adapter is shutting down", Code.Unavailable));
    });
  };
  if (life?.aborted) {
    onLife();
  } else {
    life?.addEventListener("abort", onLife, { once: true });
  }

  const reader = (async () => {
    try {
      for await (const request of requests) {
        if (stopping) {
          break;
        }
        loop.onFrame(request);
      }
    } catch (err) {
      if (!stopping) {
        await loop.close(cancelledReason("execute stream broke"));
        out.fail(err);
        return;
      }
    }
    if (!stopping) {
      // The host closed its side: cancel what is running, send the last
      // outcomes, then end the stream.
      await loop.close(cancelledReason("execute stream closed"));
      out.end();
    }
  })();

  try {
    for await (const response of out) {
      if (ctx.signal.aborted) {
        break;
      }
      yield response;
    }
  } finally {
    clearInterval(stats);
    life?.removeEventListener("abort", onLife);
    if (ctx.signal.aborted) {
      await loop.close(cancelledReason("execute stream cancelled"));
    }
    void reader;
  }
}

/**
 * Serves `handler` as a typhon.adapter.v1 AdapterService (gRPC over HTTP/2)
 * on a Unix socket, until `options.signal` aborts or the process gets
 * SIGINT or SIGTERM. Stopping ends open Execute streams and aborts their
 * operations; calls still running after the grace are cut off. The
 * handler's shutdown runs once before serve resolves.
 *
 * @example
 * await serve({
 *   describe: () => ({ name: "kv", kinds: [{ name: "get", interactionShape: InteractionShape.CALL }] }),
 *   async execute(op, ctx) {
 *     const { key } = ctx.json<{ key: string }>();
 *     const value = await store.get(key, { signal: ctx.signal });
 *     return { capturesJson: new TextEncoder().encode(JSON.stringify({ value })) };
 *   },
 * });
 */
export async function serve(handler: AdapterHandler, options: ServeOptions = {}): Promise<void> {
  const socket = options.socket ?? socketFromArgs();
  if (socket === undefined || socket === "") {
    throw new Error("no socket: pass options.socket or run with -socket <path> (the engine passes it)");
  }
  // Fail fast on a descriptor the host would refuse.
  checkDescriptor(await handler.describe());

  const stop = new AbortController();
  const life = options.signal === undefined ? stop.signal : AbortSignal.any([stop.signal, options.signal]);
  const routes = createAdapterRoutes(handler, { signal: life, statsIntervalMs: options.statsIntervalMs });
  const server = http2.createServer(connectNodeAdapter({ routes, grpc: true, connect: false, grpcWeb: false }));
  const sessions = new Set<http2.Http2Session>();
  server.on("session", (session) => {
    sessions.add(session);
    session.once("close", () => sessions.delete(session));
  });

  removeStaleSocket(socket);
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socket, () => {
      server.off("error", reject);
      resolve();
    });
  });
  options.onListening?.(socket);

  const onSignal = (): void => stop.abort();
  const handleSignals = options.handleSignals ?? true;
  if (handleSignals) {
    process.once("SIGINT", onSignal);
    process.once("SIGTERM", onSignal);
  }

  let serveError: unknown;
  await new Promise<void>((resolve) => {
    if (life.aborted) {
      resolve();
      return;
    }
    life.addEventListener("abort", () => resolve(), { once: true });
    server.once("error", (err) => {
      serveError = err;
      resolve();
    });
  });

  if (handleSignals) {
    process.off("SIGINT", onSignal);
    process.off("SIGTERM", onSignal);
  }
  stop.abort();
  const closed = new Promise<void>((resolve) => server.close(() => resolve()));
  for (const session of sessions) {
    session.close();
  }
  const graceMs = options.shutdownGraceMs ?? 5000;
  const force = setTimeout(() => {
    for (const session of sessions) {
      session.destroy();
    }
  }, graceMs);
  await closed;
  clearTimeout(force);
  removeStaleSocket(socket);

  let shutdownError: unknown;
  try {
    await shutdownFor(handler)(create(ShutdownRequestSchema, { reason: "serve stopped" }));
  } catch (err) {
    shutdownError = err;
  }
  if (serveError !== undefined) {
    throw serveError;
  }
  if (shutdownError !== undefined) {
    throw shutdownError;
  }
}

function removeStaleSocket(path: string): void {
  try {
    if (lstatSync(path).isSocket()) {
      rmSync(path, { force: true });
    }
  } catch {
    // Missing: nothing to remove.
  }
}
