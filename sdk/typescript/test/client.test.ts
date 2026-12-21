import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { create } from "@bufbuild/protobuf";
import { timestampFromMs } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError, createRouterTransport } from "@connectrpc/connect";
import { describe, expect, it } from "vitest";
import { controllerUrl, phaseName, RunEndedError, TyphonClient, verdictOf } from "../src/client/client.js";
import { durationNanos, toDuration } from "../src/client/duration.js";
import { RunRequest } from "../src/client/run-request.js";
import { RunAdminService, RunSummarySchema } from "../src/gen/typhon/worker/v1/run_admin_pb.js";
import { RunPhase } from "../src/gen/typhon/worker/v1/run_status_pb.js";
import { WorkerControlService } from "../src/gen/typhon/worker/v1/worker_control_pb.js";

describe("durations", () => {
  it("parses Go-style text and milliseconds", () => {
    expect(durationNanos("250ms")).toBe(250_000_000n);
    expect(durationNanos("1h30m")).toBe(5_400_000_000_000n);
    expect(durationNanos("1.5s")).toBe(1_500_000_000n);
    expect(durationNanos("0")).toBe(0n);
    expect(durationNanos(1500)).toBe(1_500_000_000n);
    expect(toDuration("90s")).toMatchObject({ seconds: 90n, nanos: 0 });
    expect(() => durationNanos("5")).toThrow(/unit/);
    expect(() => durationNanos("-1s")).toThrow();
    expect(() => durationNanos(-1)).toThrow();
    expect(() => durationNanos("")).toThrow();
  });
});

describe("controllerUrl", () => {
  it("turns an address into a base URL as the CLI does", () => {
    expect(controllerUrl("127.0.0.1:9090", false)).toBe("http://127.0.0.1:9090");
    expect(controllerUrl("ctl:9090", true)).toBe("https://ctl:9090");
    expect(controllerUrl("dns:///ctl:9090", false)).toBe("http://ctl:9090");
    expect(controllerUrl("https://ctl:9090/", true)).toBe("https://ctl:9090");
    expect(() => controllerUrl("http://ctl:9090", true)).toThrow(/https/);
  });
});

describe("RunRequest", () => {
  it("builds a request with every setting", () => {
    const r = new RunRequest()
      .scenario("checkout.yaml", "name: checkout")
      .file("data/users.csv", "id\n1\n")
      .workers(4)
      .minWorkers(3)
      .executionId("exec-1")
      .maxLostShare(0.01)
      .maxArrivals(1000)
      .gates("missed_arrival_rate=lte:0.02")
      .team("payments")
      .allowPause()
      .registerTimeout("2m")
      .finishGrace(30_000)
      .tokenTtl("1h")
      .prepareTimeout("1m")
      .build();
    expect(r.files.map((f) => f.path)).toEqual(["checkout.yaml", "data/users.csv"]);
    expect(r.scenarioPaths).toEqual(["checkout.yaml"]);
    expect(r).toMatchObject({
      workerCount: 4,
      minWorkerCount: 3,
      executionId: "exec-1",
      maxLostShare: 0.01,
      maxArrivals: 1000n,
      gates: ["missed_arrival_rate=lte:0.02"],
      team: "payments",
      allowPause: true,
      noQueue: false,
    });
    expect(r.registerTimeout?.seconds).toBe(120n);
    expect(r.finishGrace?.seconds).toBe(30n);
    expect(r.queueTimeout).toBeUndefined();
  });

  it("refuses what the controller would refuse", () => {
    expect(() => new RunRequest().workers(0)).toThrow();
    expect(() => new RunRequest().maxLostShare(1)).toThrow();
    expect(() => new RunRequest().team("bad team")).toThrow();
    expect(() => new RunRequest().file("../x.yaml", "")).toThrow(/inside/);
    expect(() => new RunRequest().file("/abs.yaml", "")).toThrow(/relative/);
    expect(() => new RunRequest().file("a.csv", "").build()).toThrow(/no scenario/);
    expect(() => new RunRequest().scenario("a.yaml", "").workers(2).minWorkers(3).build()).toThrow(/minWorkers/);
    expect(() => new RunRequest().scenario("a.yaml", "").noQueue().queueTimeout("1m").build()).toThrow(/noQueue/);
    expect(() => new RunRequest().scenario("a.yaml", "").file("a.yaml", "")).toThrow(/twice/);
  });

  it("reads files relative to the first scenario's directory", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "typhon-plan-"));
    mkdirSync(path.join(dir, "plans", "data"), { recursive: true });
    writeFileSync(path.join(dir, "plans", "a.yaml"), "name: a\n");
    writeFileSync(path.join(dir, "plans", "data", "u.csv"), "id\n");
    writeFileSync(path.join(dir, "outside.csv"), "x\n");
    const r = (
      await RunRequest.fromFiles([path.join(dir, "plans", "a.yaml"), path.join(dir, "plans", "data", "u.csv")])
    ).build();
    expect(r.files.map((f) => f.path)).toEqual(["a.yaml", "data/u.csv"]);
    expect(r.scenarioPaths).toEqual(["a.yaml"]);
    await expect(
      RunRequest.fromFiles([path.join(dir, "plans", "a.yaml"), path.join(dir, "outside.csv")]),
    ).rejects.toThrow(/outside/);
  });
});

function summary(runId: string, extra: Parameters<typeof create<typeof RunSummarySchema>>[1] = {}) {
  return create(RunSummarySchema, { runId, phase: RunPhase.RUNNING, ...extra });
}

describe("TyphonClient", () => {
  it("sends the bearer token, follows list pages, and waits for a verdict", async () => {
    const auth: string[] = [];
    let polls = 0;
    const transport = createRouterTransport(({ service }) => {
      service(RunAdminService, {
        createRun(req, ctx) {
          auth.push(ctx.requestHeader.get("Authorization") ?? "");
          expect(req.workerCount).toBe(2);
          return { runId: "r1", operatorToken: "op-tok", run: summary("r1", { phase: RunPhase.QUEUED }) };
        },
        listRuns(req) {
          if (req.pageToken === "") return { runs: [summary("a"), summary("b")], nextPageToken: "p2" };
          return { runs: [summary("c")] };
        },
        getRun(req, ctx) {
          auth.push(ctx.requestHeader.get("Authorization") ?? "");
          polls++;
          if (polls < 3) return { run: summary(req.runId) };
          return {
            run: summary(req.runId, {
              phase: RunPhase.COMPLETED,
              finishTime: timestampFromMs(Date.now()),
              exitCode: 1,
            }),
          };
        },
        cancelRun(req) {
          if (req.runId !== "r1") throw new ConnectError("no run", Code.NotFound);
          return { run: summary("r1", { phase: RunPhase.ABORTED }) };
        },
      });
    });
    const typhon = new TyphonClient({ transport, token: "admin" });
    const created = await typhon.createRun(new RunRequest().scenario("a.yaml", "x").workers(2));
    expect(created.run?.phase).toBe(RunPhase.QUEUED);
    expect(auth[0]).toBe("Bearer admin");

    const ids: string[] = [];
    for await (const s of typhon.listRuns()) ids.push(s.runId);
    expect(ids).toEqual(["a", "b", "c"]);

    const updates: RunPhase[] = [];
    const done = await typhon
      .withToken("op-tok")
      .waitForRun("r1", { pollInterval: 1, onUpdate: (s) => updates.push(s.phase) });
    expect(verdictOf(done.exitCode ?? 3)).toBe("fail");
    expect(updates).toEqual([RunPhase.RUNNING, RunPhase.RUNNING, RunPhase.COMPLETED]);
    expect(auth.slice(1)).toEqual(["Bearer op-tok", "Bearer op-tok", "Bearer op-tok"]);

    expect((await typhon.cancelRun("r1")).phase).toBe(RunPhase.ABORTED);
    await expect(typhon.cancelRun("nope")).rejects.toMatchObject({ code: Code.NotFound });
  });

  it("throws RunEndedError for a run that finished without a verdict", async () => {
    const transport = createRouterTransport(({ service }) => {
      service(RunAdminService, {
        getRun: (req) => ({
          run: summary(req.runId, {
            phase: RunPhase.ABORTED,
            finishTime: timestampFromMs(Date.now()),
            errorMessage: "cancelled while queued",
          }),
        }),
      });
    });
    await expect(new TyphonClient({ transport }).waitForRun("q")).rejects.toBeInstanceOf(RunEndedError);
  });

  it("streams WatchRun statuses", async () => {
    const transport = createRouterTransport(({ service }) => {
      service(WorkerControlService, {
        async *watchRun(req) {
          expect(req.interval?.nanos).toBe(200_000_000);
          yield { status: { runId: "r", phase: RunPhase.RUNNING } };
          yield { status: { runId: "r", phase: RunPhase.COMPLETED, exitCode: 0 } };
        },
      });
    });
    const phases = [];
    for await (const s of new TyphonClient({ transport }).watchRun("r", { interval: "200ms" })) phases.push(s.phase);
    expect(phases).toEqual([RunPhase.RUNNING, RunPhase.COMPLETED]);
  });

  it("names phases and verdicts as the CLI does", () => {
    expect(phaseName(RunPhase.FINALIZING)).toBe("finalizing");
    expect([0, 1, 2, 3].map(verdictOf)).toEqual(["pass", "fail", "invalid", "error"]);
  });
});
