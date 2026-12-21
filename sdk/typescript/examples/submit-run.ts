/**
 * Submits a scenario to a multi-run controller, waits for its verdict and
 * exits with the verdict's code, like `typhon controller submit --wait`.
 * Start the workers with the join token it prints.
 *
 *   TYPHON_ADMIN_TOKEN=... node dist-examples/submit-run.js plans/checkout.yaml plans/users.csv
 */
import { phaseName, RunRequest, TyphonClient, verdictOf } from "typhon-sdk/client";

const files = process.argv.slice(2);
const typhon = new TyphonClient({
  controller: process.env.TYPHON_CONTROLLER ?? "127.0.0.1:9090",
  token: process.env.TYPHON_ADMIN_TOKEN,
});

const request = (await RunRequest.fromFiles(files)).workers(2).team("checkout").registerTimeout("2m");
const run = await typhon.createRun(request);
console.log(`run ${run.runId}: start workers with --token ${run.joinToken}`);

const done = await typhon.withToken(run.operatorToken).waitForRun(run.runId, {
  onUpdate: (s) => console.error(`${s.runId} ${phaseName(s.phase)} registered=${s.registeredCount}/${s.workerCount}`),
});
const code = done.exitCode ?? 3;
console.log(`${done.runId}: ${verdictOf(code)} (exit ${code})`);
process.exit(code);
