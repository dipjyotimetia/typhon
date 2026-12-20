# Strict executions on Kubernetes

The strict profile runs one distributed execution so that its result can be
read back from its own evidence volume after the controller, the workers and
the CI job that launched them are gone, and so that no crash, retry or lost
acknowledgement can turn into a pass. It uses the same single controller,
fixed worker slots and fleet verdict as every other distributed run. It adds
no service, database, broker, operator or CRD.

It is opt-in. Without `--strict` / `--execution-id`, `provision`,
`controller`, `worker` and `local` behave exactly as before.

Status (issue #31):

- Done: immutable executions with recoverable evidence.
- Done: the fleet stops when a worker is lost after the start.
- Done: the strict controller waits for prepared workers before it commits
  the start.
- Not yet done: qualification on kind, GKE and serverless platforms, which
  needs real provider runs.

A distributed run without `--strict` / `--execution-id` is called a
**standard run** below.

## Quick start

```bash
export TYPHON_SECRET=$(openssl rand -hex 32)
kubectl -n load create secret generic typhon-auth --from-literal=secret=$TYPHON_SECRET

IMAGE=ghcr.io/you/typhon@sha256:... NAMESPACE=load \
  deploy/k8s/strict/run-and-collect.sh checkout.yaml --workers 4
```

[`run-and-collect.sh`](../deploy/k8s/strict/run-and-collect.sh) renders the
execution, prints its id, submits it create-only and then runs
[`collect.sh`](../deploy/k8s/strict/collect.sh), which you can also run
again on its own later with `EXECUTION_ID=...` if the CI job died. Collection
pins its Kubernetes context and refuses to overwrite an existing `OUT`.
The default output is `typhon-evidence/<execution id>`. If a previous copy
exists, keep it and choose a fresh `OUT`. The collector treats a denied or
unreachable Kubernetes API as unknown, never as proof that a controller has
stopped. The source claim is purged only after a matching local copy has
been installed, re-verified and flushed; set `KEEP_CLAIM=1` to retain it.

By hand:

```bash
typhon provision checkout.yaml --strict --workers 4 \
  --image ghcr.io/you/typhon@sha256:... --evidence-size 1Gi \
  --mint-join-token --out run.yaml        # prints "execution id: x..."
kubectl create -f run.yaml                # create-only, never apply
```

## What is different

| | Standard run | Strict execution |
| --- | --- | --- |
| Run id (wire, labels, object names) | the scenario `name:` | an opaque execution id, `x` + 24 random base32 characters, or `--execution-id` |
| Evidence directory | `<plan>-<UTC time>-<8 hex>/` under the evidence volume, new for every run | the execution id |
| Plan and its digest | unchanged | unchanged: the id is never written into the plan |
| Same scenario run again | a new `<plan>-<time>-<suffix>` directory; nothing is cleared | a new execution id and directory; nothing is cleared |
| Evidence volume | `emptyDir`, or `--evidence-claim` / `--evidence-size` | a claim of its own (`--evidence-size` required, `--evidence-claim` refused) |
| Submit | `kubectl apply --server-side` | `kubectl create` (create-only) |
| Cleanup | deletes every object, the claim included | deletes compute only; the claim is purged by name after export |
| Image | any; a warning when not pinned | must be pinned by digest; workers must report the controller's build |
| Data files | workers must agree with each other | workers must match the data the controller was given |
| Uploaded bundles | the latest upload of a worker replaces the earlier one | the first accepted bundle of a slot is committed with a receipt and never replaced |
| Result | the controller's exit code and `merged/summary.json` | `final.json`, verified by `typhon collect` |
| Correlator Deployment | `--correlator` | refused for now: workers use a local correlator, so external callbacks cannot reach them |
| Common start | registration is sufficient; engine setup follows Start | all slots acknowledge setup for their current lease, then receive one future start |
| Worker lost after start | its slot fails over to a replacement; the verdict is invalid (`worker_failover`), unless `--max-lost-share` tolerates its share (ADR-024) | no replacement: the controller stops every other worker at once, stops waiting for the lost slot and commits an invalid verdict (`worker_lost`); with `--max-lost-share` the rest keep running and the verdict judges `lost_load_share` against the tolerance bound in `admission.json` |
| Quorum start | `--min-workers K`: the plan is re-sharded at Start (ADR-025) | `--min-workers K` seals the fleet first: `fleet-seal.json` fixes the started slots and roster with new fences, and only then do the sealed workers prepare, once, for their share (ADR-031; see below) |
| Spare workers | `--spare-workers`, `worker --spare`: take over a failed slot at any time | only before the start (before the seal in a quorum): a free slot or one whose holder's lease lapsed; after the start a spare exits 0 |
| Controller restart | the run is lost, unless the controller runs with `--resume --evidence-id` (ADR-032): the run then keeps a journal, never hands a started slot on, and a restarted controller resumes it | with `--resume` the new controller resumes the execution from its journal (ADR-026); without it the execution is never run again |
| Worker Job retries | a retry per replica, and pods lost to a node drain are replaced | none (`backoffLimit: 0`, no disruption exception), unless the render has spares, a quorum or `--max-lost-share`: then as a standard run, and every pod runs with `--spare`, so a pod started again after the start exits 0 |

The controller notices a lost worker from its lease alone, when it runs out
without a renewal (`--lease-ttl`), so no replacement has to register first.
The healthy workers get an AbortScenario at once, and every heartbeat
answer after that repeats it as Stop, so a worker that missed the frame
still stops; ops already in flight finish or are cut by the worker's own
stop. The lost worker stops its own load when it sees its lease lapse.

Not a loss:

- a lease that runs out after the worker uploaded, or while its upload is
  being written to the evidence volume;
- a lease that runs out after the hard end (in the graceful stop), even
  before the controller has moved the run to finalizing. A missing upload
  then follows the `--finish-grace` rule and the verdict is invalid as
  `missing_worker_evidence`.

An interrupted run (SIGINT) stops waiting for lost slots at once.

## The evidence directory

The controller keeps one directory per execution under its evidence
directory, `<evidence-dir>/<execution id>/`. Each file is published once,
from a synced staging file linked into place, and never overwritten:

| File | Written | Meaning |
| --- | --- | --- |
| (the directory itself) | first thing at `Open`, with one `mkdir` | the claim. A second controller, a retried pod or a rerun of the same id finds it and refuses to admit the execution. It is never released. |
| `admission.json` | at `Open` | execution id, plan name and digest, data digest, image, engine version, slots, owner (pod name/pid), admission time, hard end, and for a strict quorum `min_workers` |
| `fleet-seal.json` | strict quorum only: at the seal, before any worker is told what to prepare | planned and sealed slot counts, quorum, and the sealed roster (worker, new fence per slot) |
| `start-intent.json` | at `Start`, before any StartScenario frame or heartbeat start is visible | from here on the execution may have sent load; it records the prepared roster (worker, fence per slot) and the scheduled start |
| `controller-alive.json` | with `--resume`, rewritten every 2 s while the run is under way | when the controller was last up (the start of an outage); the one file that is replaced |
| `resume-NNN.json` | with `--resume`, when a restarted controller resumes the execution | the outage: last alive, resumed at, length |
| `run-state.json` | with `--resume`, replaced (synced) before a pause, resume, interrupt or abort goes out, and after a worker loss stops the load | paused, was paused, interrupted, worker lost, aborted: a resumed controller keeps them, and does not resume an aborted execution |
| `workers/slot-NNN.zip`, `workers/slot-NNN.receipt.json` | at each slot's first accepted upload | the bundle, then its receipt (worker, fence, sha256, size). The bundle must carry the admitted plan and name the execution in `run.json`. |
| `merged/` | at `Finish` | the merged evidence, the same layout as a standard run |
| `final.json` | last, after every merged file was synced and checksummed | the commit point: verdict, coverage (`slots` is the started count; a quorum of fewer than planned adds `planned_slots`), receipts and the checksum of every merged file |

An identical upload retry (a lost acknowledgement) gets the stored receipt
back, also while the run is finalizing or after it completed, and is not
counted again. Different bytes for a committed slot, a stale fence, or a
bundle of another plan or execution are refused.

## Reading the result: `typhon collect`

```bash
typhon collect <evidence-dir>/<execution id> [--json] [--out DIR | --tar] [--hold 15m]
```

`collect` verifies the directory, or an exported copy of it, and exits with
the code the committed evidence supports:

| Exit | When |
| --- | --- |
| 0 pass, 1 objective fail | only a verified `final.json` with complete coverage: every required merged record is listed and hashed, the result agrees with the merged summary, and every slot has a distinct verified receipt and bundle |
| 2 invalid | a committed invalid result, or an execution with a start intent and no verified commit: no `final.json` (the controller died during load or mid-merge), a checksum that does not match, a missing or corrupt record |
| 3 setup failure | a claim without admission or start, or admitted without start (sealed or not), and no later execution evidence. Missing earlier records in an otherwise populated copy are invalid, not a setup failure |
| 4 collection error | the directory could not be read or exported. Not a verdict, and never a reason to rerun the execution or purge its claim: collect again later |

An execution admitted with `min_workers` below its slots must have a
`fleet-seal.json` that matches the admission (planned slots, quorum, a
sealed count between the quorum and the plan) and whose roster is exactly
the start intent's; `final.json` then covers the sealed slot count and
names the planned one. A seal without such an admission is invalid. A
`collect` built before strict quorums compares `final.json`'s slots with the
admission's, so it calls a quorum of fewer than planned invalid (exit 2):
collect a strict quorum with this build or later.

Never read the verdict from the controller Job's status: exits 1 and 2 both
fail the Job, and a controller killed after its commit fails it too, while
`final.json` still holds the committed result.

`--out` copies the execution directory to a new or empty directory. `--tar`
writes it to stdout (the result line goes to stderr), which is how the
helper pod in `collect.sh` exports it through `kubectl exec`: the image is
distroless, so `kubectl cp` cannot work. `--hold` keeps that helper pod up
for the exec.

## Storage requirements

The claim's filesystem must support atomic `mkdir`, hard links that fail on
an existing name, `fsync` of files and directories, and writes by the
image's nonroot user through `fsGroup` (65532). Block-backed
`ReadWriteOnce` volumes (ext4, xfs) do. Check your storage class before
relying on it; SMB-backed volumes, for example, may not support hard links,
and the controller then refuses to admit the execution instead of running
without durable evidence.

## Prepared start and time limits

Strict workers validate the allow-list and arrival budget, run setup, load
inputs and secrets, prepare adapters, initialize the engine and sample the
controller clock. Setup can open connections to a dependency. No scenario
journey or scheduled operation starts during this phase. Each worker echoes
its current lease's fence after setup. The controller records the prepared
roster in start intent and requires the same roster at commit. A mismatch
leaves an invalid execution: collect its evidence, do not reuse the intent.
The verifier checks new slot receipts against that recorded roster.

- With `controller --auto`, `--register-timeout` bounds the combined time to
  register and prepare. A worker also stops waiting after five minutes, even
  when started by a manual controller. A failed setup before intent leaves a
  setup failure, not an objective failure.
- An expired, replaced or unfenced worker cannot reuse a previous readiness
  acknowledgment. Reconnection after Start uses the existing session/grant,
  not a fresh registration. Strict workers that receive Start after the
  barrier don't catch up or replay a shard. The fleet remains invalid if a
  partition or lost worker after commit prevents coverage.
- `/api/status` reports `preparedSlotCount` and per-worker `prepared`; the
  controller metric is `typhon_controller_slots_prepared`.
- Use the same build for the strict controller and workers. Older peers can
  still run standard runs, but cannot silently negotiate away the strict
  barrier. Distributed controllers reject an absolute Unix deadline in the
  plan: use a relative duration, or run the plan standalone. Standalone
  keeps its existing wall-deadline behavior.

## Strict quorum (`--min-workers`)

`controller --execution-id X --workers N --min-workers K` (and `controller
submit`, `provision --strict --min-workers K`) admits the execution with
`min_workers` K and seals the fleet before anything is prepared (ADR-031):

1. Workers register and hold a lease, but do not prepare
   (RegisterWorkerResponse `prepare_on_seal`).
2. When every slot is held, or `--register-timeout` passes with at least K
   live workers, the controller seals: it publishes `fleet-seal.json`
   (create-once) with the started slot count (the live holders), the
   roster in slot order, and a new fencing token for each, above every
   token granted before. Under K, nothing is sealed and the run aborts
   (exit 3). From the seal on, RegisterWorker grants no slot (a spare keeps
   waiting and exits 0 at the start).
3. Only then is each sealed worker told its share (a PrepareScenario,
   repeated on every heartbeat answer): the plan re-sharded over the
   sealed count, as a standard quorum start does. It prepares once, for that
   share, and acknowledges the sealed fence; an acknowledgement of an
   earlier fence never counts.
4. `--prepare-timeout` (5m) bounds the preparation; each sealed worker is
   told to wait that long plus the start lead and a minute for its start.
   The start intent must name exactly the sealed roster; a sealed worker
   that was lost or did not prepare in time aborts the run before any load
   (exit 3). The fleet is never sealed again.

The verdict records `workers_started` and fleet.json `quorum` when fewer
than N started. In interactive mode type `seal`, wait for every sealed
worker to prepare (`/api/status` `preparedSlotCount`), then `start`. With
`--resume` a restarted controller resumes the sealed fleet; it refuses
another `--min-workers`, and an execution admitted as a quorum that has no
seal.

## Controller restart (`--resume`)

With `controller --resume` (and `provision --strict --resume`, which also
lets the controller Job start a new pod after a crash, never after a
verdict exit code), a controller started again with the same execution id,
evidence directory, plan, data, build, worker count and `--max-lost-share`
resumes the execution instead of refusing it (a strict quorum also needs
the same `--min-workers`, and resumes its sealed fleet):

- it reads `admission.json` (and checks all of the above against it, and
  that the auth secret is the one admitted: `admission.json` records
  `secret_check`, an HMAC of a fixed label under the secret, never the
  secret; admissions of older builds have none and are not checked),
  `start-intent.json` (the roster with its fences and the scheduled start)
  and every committed receipt with its bundle (checksums verified);
- it gives each roster worker a live lease with its recorded fence for the
  lease TTL plus 10 s, so the workers' sessions reconnect and renew; its
  command state version starts past the old controller's;
- the outage, from the last `controller-alive.json` to the resume, is
  journaled in `resume-NNN.json`, listed in fleet.json
  (`controller_outages`) and recorded in the verdict as
  `controller_outage_seconds` (it fails only when it outlasted the hard
  end, the graceful stop and the workers' 10-minute upload window).

Workers of a `--resume` execution are told (RegisterWorkerResponse
`autonomous_until_hard_end`) that once started they keep their load until
the hard end even when their lease cannot be renewed, keep reconnecting,
and retry their upload until 10 minutes after the hard end and graceful
stop. That is safe only because a strict slot is never handed to another
worker. The live view has a gap during the outage; the evidence does not.
A roster worker whose lease lapsed while the controller stayed up (a
partition) renews it at its own fence when it reaches the controller
again, and uploads. A worker whose evidence never arrives is a missing
slot, and because it may have sent its whole share, the verdict is
invalid (`autonomous_slot_unaccounted`) even within `--max-lost-share`;
`admission.json` records `"resumable": true` and `collect` agrees. A
controller resumed with `--auto` waits for uploads at least the lease
TTL plus 10 s after it is back. A resuming binary must report the
admitted build.

- it restores the journaled run state (`run-state.json`): a paused
  execution resumes paused and still fails `paused_arrival_rate`, an
  interrupted one stays interrupted (invalid), and one that stopped for a
  lost worker stays stopped.

An execution that was admitted but never wrote its start intent, or whose
intent comes from an older build (no scheduled start), or that already has
`final.json`, or that was aborted, is not resumed: collect it. A controller
with another `--secret` is refused (exit 3).

A run without `--execution-id` can resume too, with `controller --resume
--evidence-id ID` (ADR-032; see the user guide): it journals the same
facts under `<evidence-dir>/<ID>/journal/` and follows the same rule that a
started slot is never handed on, but it has no admission, receipts per
slot or `final.json`, and is not read by `typhon collect`.

## Not yet supported

- **Provider-neutral execution and evidence.** A strict PVC and an in-memory
  single controller do not make a resumable cloud run. Reuse the controller
  and the fixed-slot verdict. Design a private, bounded worker/coordinator
  connection and conditional create-once evidence in native object storage
  before treating Cloud Run Jobs + Cloud Storage, AWS Batch/Fargate + S3, or
  Azure Container Apps Jobs + Blob as supported. Never replay load on
  coordinator loss; retry collection only. Do not introduce a second
  controller, queue, or workflow engine just for job launch.
- **Qualification.** Run kind and GKE against a synthetic target first.
  Verify cold-worker prep, controller loss after start and after commit,
  duplicate delivery, and evidence export independent of the launch job.
  Repeat the same cases on each provider before claiming serverless support.

## Evidence directories are never removed

Neither a standard run nor a strict execution deletes an earlier run's
evidence: every run adds a directory of its own (its worker bundles under
`workers/` and the merged evidence under `merged/`) to the evidence volume,
and the controller never prunes them. A long-lived evidence claim
(`--evidence-claim`) therefore grows with every run, by about the sum of
the worker bundles plus the merged evidence. Size it for the runs it will
keep, and export and delete old directories yourself (or give each run its
own claim, as strict executions do).
