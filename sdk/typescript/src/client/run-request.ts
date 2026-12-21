import { readFile } from "node:fs/promises";
import * as path from "node:path";
import { create } from "@bufbuild/protobuf";
import { type CreateRunRequest, CreateRunRequestSchema, PlanFileSchema } from "../gen/typhon/worker/v1/run_admin_pb.js";
import { type DurationInput, toDuration } from "./duration.js";

const TEAM = /^[A-Za-z0-9._-]{0,64}$/;

function isScenario(p: string): boolean {
  return p.endsWith(".yaml") || p.endsWith(".yml");
}

/**
 * Checks a plan file path the way the controller does: slash-separated,
 * relative, and inside the plan's root.
 */
export function checkPlanPath(p: string): void {
  if (p === "" || p.startsWith("/") || p.includes("\\") || /^[A-Za-z]:/.test(p)) {
    throw new Error(`plan file path ${JSON.stringify(p)} must be a relative, slash-separated path`);
  }
  if (p.split("/").some((part) => part === ".." || part === "")) {
    throw new Error(`plan file path ${JSON.stringify(p)} must stay inside the plan's root`);
  }
}

/**
 * Builds a CreateRunRequest: the plan's files and how to run them. Setters
 * check their argument at once; {@link build} checks the whole request
 * the way `typhon controller submit` does before it calls the controller.
 *
 * @example
 * const request = (await RunRequest.fromFiles(["plans/checkout.yaml", "plans/users.csv"]))
 *   .workers(4)
 *   .minWorkers(3)
 *   .team("payments")
 *   .registerTimeout("2m")
 *   .build();
 */
export class RunRequest {
  private readonly files = new Map<string, Uint8Array>();
  private readonly scenarios: string[] = [];
  private workerCount = 1;
  private minWorkerCount = 0;
  private executionIdValue = "";
  private maxLostShareValue = 0;
  private maxArrivalsValue = 0n;
  private gatesValue: string[] = [];
  private teamValue = "";
  private allowPauseValue = false;
  private noQueueValue = false;
  private durations: Partial<
    Record<"registerTimeout" | "finishGrace" | "tokenTtl" | "queueTimeout" | "prepareTimeout", DurationInput>
  > = {};

  /**
   * Reads files from disk as a plan, as `typhon controller submit` does:
   * each file is named by its path relative to the first file's directory,
   * which every file must stay inside. Files ending in .yaml or .yml are
   * the scenarios to compile, in the order given.
   */
  static async fromFiles(paths: readonly string[]): Promise<RunRequest> {
    if (paths.length === 0) {
      throw new Error("no files");
    }
    const base = path.dirname(path.resolve(paths[0] as string));
    const request = new RunRequest();
    for (const p of paths) {
      const abs = path.resolve(p);
      const rel = path.relative(base, abs);
      if (rel === "" || rel.startsWith("..") || path.isAbsolute(rel)) {
        throw new Error(`${p} is outside ${base}, the first scenario's directory`);
      }
      const name = rel.split(path.sep).join("/");
      const content = new Uint8Array(await readFile(abs));
      if (isScenario(name)) {
        request.scenario(name, content);
      } else {
        request.file(name, content);
      }
    }
    return request;
  }

  /** Adds a scenario: a file the controller compiles, in the order added. */
  scenario(filePath: string, content: string | Uint8Array): this {
    this.file(filePath, content);
    this.scenarios.push(filePath);
    return this;
  }

  /** Adds a file the scenarios read, such as a data file. */
  file(filePath: string, content: string | Uint8Array): this {
    checkPlanPath(filePath);
    if (this.files.has(filePath)) {
      throw new Error(`plan file ${JSON.stringify(filePath)} is added twice`);
    }
    this.files.set(filePath, typeof content === "string" ? new TextEncoder().encode(content) : content);
    return this;
  }

  /** Worker slots the plan is sharded over; at least 1. Default 1. */
  workers(n: number): this {
    if (!Number.isInteger(n) || n < 1 || n > 0xffffffff) {
      throw new RangeError(`workers ${n} must be a whole number of at least 1`);
    }
    this.workerCount = n;
    return this;
  }

  /** Quorum start: start with at least this many workers when the register timeout passes. 0 waits for all. */
  minWorkers(n: number): this {
    if (!Number.isInteger(n) || n < 0 || n > 0xffffffff) {
      throw new RangeError(`minWorkers ${n} must be a whole number of at least 0`);
    }
    this.minWorkerCount = n;
    return this;
  }

  /** Strict profile: run as this execution id. */
  executionId(id: string): this {
    this.executionIdValue = id;
    return this;
  }

  /** Tolerated share of lost load, 0 <= share < 1. */
  maxLostShare(share: number): this {
    if (!(share >= 0 && share < 1)) {
      throw new RangeError(`maxLostShare ${share} must be at least 0 and below 1`);
    }
    this.maxLostShareValue = share;
    return this;
  }

  /** Per-scenario arrival budget for the fleet. 0 schedules what the profile needs. */
  maxArrivals(n: number | bigint): this {
    const v = BigInt(n);
    if (v < 0n) {
      throw new RangeError("maxArrivals must not be negative");
    }
    this.maxArrivalsValue = v;
    return this;
  }

  /** Validity gate overrides, as `--gate` takes them, such as "missed_arrival_rate=lte:0.02". */
  gates(...gates: string[]): this {
    this.gatesValue = [...this.gatesValue, ...gates];
    return this;
  }

  /** A label for the team that owns the run: at most 64 characters of [A-Za-z0-9._-]. */
  team(team: string): this {
    if (!TEAM.test(team)) {
      throw new Error(`team ${JSON.stringify(team)} must be at most 64 characters of [A-Za-z0-9._-]`);
    }
    this.teamValue = team;
    return this;
  }

  /** Let a paused run pass. */
  allowPause(allow = true): this {
    this.allowPauseValue = allow;
    return this;
  }

  /** Refuse the run at once when it cannot be admitted now, even when the controller queues runs. */
  noQueue(refuse = true): this {
    this.noQueueValue = refuse;
    return this;
  }

  /** How long to wait for the workers to register. Controller default: 5m. */
  registerTimeout(d: DurationInput): this {
    return this.duration("registerTimeout", d);
  }

  /** How long after the hard end to wait for uploads. Controller default: 2m plus 250ms per worker. */
  finishGrace(d: DurationInput): this {
    return this.duration("finishGrace", d);
  }

  /** How long the returned tokens stay good. */
  tokenTtl(d: DurationInput): this {
    return this.duration("tokenTtl", d);
  }

  /** The longest this run may wait in the controller's queue, if shorter than the controller's own. */
  queueTimeout(d: DurationInput): this {
    return this.duration("queueTimeout", d);
  }

  /** Strict quorum: how long sealed workers may take to prepare. Controller default: 5m. */
  prepareTimeout(d: DurationInput): this {
    return this.duration("prepareTimeout", d);
  }

  private duration(key: keyof RunRequest["durations"], d: DurationInput): this {
    toDuration(d); // check now, not at build
    this.durations[key] = d;
    return this;
  }

  /** Checks the request as a whole and returns it. */
  build(): CreateRunRequest {
    if (this.scenarios.length === 0 && ![...this.files.keys()].some(isScenario)) {
      throw new Error("no scenario (.yaml or .yml) among the files");
    }
    if (this.minWorkerCount > this.workerCount) {
      throw new RangeError(`minWorkers ${this.minWorkerCount} is more than workers ${this.workerCount}`);
    }
    if (this.noQueueValue && this.durations.queueTimeout !== undefined) {
      throw new Error("queueTimeout limits a queued run, and noQueue never queues one");
    }
    const files = [...this.files].map(([p, content]) => create(PlanFileSchema, { path: p, content }));
    const d = (key: keyof RunRequest["durations"]) => {
      const v = this.durations[key];
      return v === undefined ? undefined : toDuration(v);
    };
    return create(CreateRunRequestSchema, {
      files,
      scenarioPaths: [...this.scenarios],
      workerCount: this.workerCount,
      minWorkerCount: this.minWorkerCount,
      executionId: this.executionIdValue,
      maxLostShare: this.maxLostShareValue,
      maxArrivals: this.maxArrivalsValue,
      registerTimeout: d("registerTimeout"),
      finishGrace: d("finishGrace"),
      allowPause: this.allowPauseValue,
      gates: [...this.gatesValue],
      team: this.teamValue,
      tokenTtl: d("tokenTtl"),
      noQueue: this.noQueueValue,
      queueTimeout: d("queueTimeout"),
      prepareTimeout: d("prepareTimeout"),
    });
  }
}
