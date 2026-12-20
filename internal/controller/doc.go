// Package controller runs distributed runs. It holds:
//
//   - the run manager for one run: it serves
//     typhon.worker.v1.WorkerControlService, fences worker leases, checks
//     caller identity before mutating the run, merges the workers' evidence
//     and judges the fleet;
//   - the multi-run host behind `typhon controller serve` (runhost*.go);
//   - the run journal that lets a strict run resume after a controller
//     restart (runjournal.go, resume.go);
//   - the worker side, which joins a controller and runs its share of the
//     plan through engine/run (worker.go, live.go).
package controller
