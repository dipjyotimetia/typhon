// Package controller is the in-memory run manager for one distributed run.
// It serves typhon.worker.v1.WorkerControlService, fences worker leases, and checks
// caller identity before mutating the run. Standalone engine/run is unchanged.
package controller
