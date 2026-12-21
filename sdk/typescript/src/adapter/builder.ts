import type {
  Operation,
  PrepareRequest,
  SessionOpen,
  ShutdownRequest,
  SubscribeRequest,
} from "../gen/typhon/adapter/v1/adapter_pb.js";
import { InteractionShape, OutcomeStatus } from "../gen/typhon/adapter/v1/adapter_pb.js";
import {
  type AdapterDescriptorInit,
  type AdapterHandler,
  type OperationContext,
  OutcomeError,
  type OutcomeInit,
  type SubscribeEvent,
} from "./handler.js";
import { RESERVED_KIND } from "./server.js";

/** How an operation kind interacts with its target. */
export type Shape = "call" | "send" | "subscribe" | "stream";

const shapes: Record<Shape, InteractionShape> = {
  call: InteractionShape.CALL,
  send: InteractionShape.SEND,
  subscribe: InteractionShape.SUBSCRIBE,
  stream: InteractionShape.STREAM,
};

/** Runs one operation of a kind; see {@link AdapterHandler.execute}. */
export type KindHandler = (
  operation: Operation,
  context: OperationContext,
) => OutcomeInit | undefined | Promise<OutcomeInit | undefined>;

/** Options of one kind. */
export interface KindOptions {
  /** Interaction shape; "call" by default. */
  shape?: Shape;
  /** JSON Schema of the payload, as an object or as JSON text. */
  schema?: object | string;
}

interface Kind {
  name: string;
  shape: InteractionShape;
  schema: string;
  run: KindHandler | undefined;
}

/**
 * Builds an {@link AdapterHandler} from one function per operation kind.
 * Operations of a kind the adapter does not offer are answered REJECTED
 * with error class `unknown_kind`.
 *
 * @example
 * const handler = new AdapterBuilder("kv")
 *   .kind("get", async (op, ctx) => {
 *     const { key } = ctx.json<{ key: string }>();
 *     return { capturesJson: encodeJson({ value: await store.get(key) }) };
 *   })
 *   .prepare(async ({ config, secrets }) => store.connect(config.url, secrets.password))
 *   .build();
 * await serve(handler);
 */
export class AdapterBuilder {
  private readonly kinds = new Map<string, Kind>();
  private prepareFn: ((request: PrepareRequest) => void | Promise<void>) | undefined;
  private shutdownFn: ((request: ShutdownRequest) => void | Promise<void>) | undefined;
  private openFn: ((open: SessionOpen) => void | Promise<void>) | undefined;
  private closeFn: ((sessionKey: string) => void | Promise<void>) | undefined;
  private subscribeFn: ((request: SubscribeRequest, signal: AbortSignal) => AsyncIterable<SubscribeEvent>) | undefined;
  private contractVersion = "";

  /**
   * @param name The adapter's name, reported by Describe and shown in the
   *   run's evidence (adapters.json).
   */
  constructor(private readonly name: string) {
    if (name === "") {
      throw new Error("an adapter needs a name");
    }
  }

  /** Adds an operation kind and the function that runs it. */
  kind(name: string, run: KindHandler, options?: KindOptions): this;
  /** Adds a kind with no function, such as a subscribe kind served by {@link subscribe}. */
  kind(name: string, options?: KindOptions): this;
  kind(name: string, runOrOptions?: KindHandler | KindOptions, maybeOptions?: KindOptions): this {
    const run = typeof runOrOptions === "function" ? runOrOptions : undefined;
    const options = (typeof runOrOptions === "function" ? maybeOptions : runOrOptions) ?? {};
    if (name === "" || name === RESERVED_KIND) {
      throw new Error(`kind ${JSON.stringify(name)} is not allowed`);
    }
    if (this.kinds.has(name)) {
      throw new Error(`kind ${JSON.stringify(name)} is already defined`);
    }
    const schema =
      options.schema === undefined
        ? ""
        : typeof options.schema === "string"
          ? options.schema
          : JSON.stringify(options.schema);
    this.kinds.set(name, { name, shape: shapes[options.shape ?? "call"], schema, run });
    return this;
  }

  /** Sets the one-time setup; throw from it to refuse the configuration. */
  prepare(fn: (request: PrepareRequest) => void | Promise<void>): this {
    this.prepareFn = fn;
    return this;
  }

  /** Sets the teardown. */
  shutdown(fn: (request: ShutdownRequest) => void | Promise<void>): this {
    this.shutdownFn = fn;
    return this;
  }

  /** Sets session open and close functions. */
  sessions(
    open: (open: SessionOpen) => void | Promise<void>,
    close?: (sessionKey: string) => void | Promise<void>,
  ): this {
    this.openFn = open;
    this.closeFn = close;
    return this;
  }

  /** Sets the Subscribe stream for subscribe-shaped kinds. */
  subscribe(fn: (request: SubscribeRequest, signal: AbortSignal) => AsyncIterable<SubscribeEvent>): this {
    this.subscribeFn = fn;
    return this;
  }

  /** Reports another 1.x contract version than this SDK's. */
  contract(version: string): this {
    this.contractVersion = version;
    return this;
  }

  /** Returns the handler. Throws when no kind was added. */
  build(): AdapterHandler {
    if (this.kinds.size === 0) {
      throw new Error(`adapter ${this.name} has no kinds`);
    }
    const kinds = new Map(this.kinds);
    const descriptor: AdapterDescriptorInit = {
      name: this.name,
      contractVersion: this.contractVersion,
      kinds: [...kinds.values()].map((k) => ({ name: k.name, interactionShape: k.shape, jsonSchema: k.schema })),
    };
    const handler: AdapterHandler = {
      describe: () => descriptor,
      execute: (operation, context) => {
        const run = kinds.get(operation.kind)?.run;
        if (run === undefined) {
          throw new OutcomeError(`adapter ${this.name} has no kind ${JSON.stringify(operation.kind)}`, {
            status: OutcomeStatus.REJECTED,
            errorClass: "unknown_kind",
          });
        }
        return run(operation, context);
      },
    };
    if (this.prepareFn !== undefined) {
      handler.prepare = this.prepareFn;
    }
    if (this.shutdownFn !== undefined) {
      handler.shutdown = this.shutdownFn;
    }
    if (this.openFn !== undefined) {
      handler.openSession = this.openFn;
    }
    if (this.closeFn !== undefined) {
      handler.closeSession = this.closeFn;
    }
    if (this.subscribeFn !== undefined) {
      handler.subscribe = this.subscribeFn;
    }
    return handler;
  }
}

/** Encodes a value as JSON bytes, for Outcome.capturesJson. */
export function encodeJson(value: unknown): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}
