package cli

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// usableCores is how many CPUs this process may run on: the Go runtime's
// default GOMAXPROCS, which since Go 1.25 is the CPU affinity mask (taskset,
// cpusets) capped by the cgroup CPU quota, rounded up. When the user set
// GOMAXPROCS, the runtime reports their value instead, so the affinity
// count stands in (the quota is then not known).
func usableCores() int {
	if userGOMAXPROCS() {
		return max(runtime.NumCPU(), 1)
	}
	return max(runtime.GOMAXPROCS(0), 1)
}

// userGOMAXPROCS reports whether the environment sets GOMAXPROCS.
func userGOMAXPROCS() bool {
	return strings.TrimSpace(os.Getenv("GOMAXPROCS")) != ""
}

// workerGOMAXPROCS is the GOMAXPROCS a local worker process gets when
// processes of them share cores: its share of the cores, at least one,
// plus one P for the scheduler's timing thread while that stays within
// the cores.
//
// Without a budget every worker sized its runtime for all the cores, so
// processes x cores Ps competed for cores: with 3 workers on 3 cores, GC
// stop-the-world pauses took 11 times as long in total as one process at
// the same rate (the runtime waits for threads the kernel has not
// scheduled). With exactly the share (one P each) the pauses were back
// to normal but the run went invalid: the timing thread sleeps with a
// syscall that gives up its P, and on waking it waited for an executor to
// yield the only P. The timing thread is asleep almost all the time, so
// the extra P adds little CPU demand; it is there so that a P is free when
// the thread wakes. It is not added beyond the cores the process may use
// (one process on 4 cores gets 4, as `typhon run` would).
func workerGOMAXPROCS(cores, processes int) int {
	cores, processes = max(cores, 1), max(processes, 1)
	share := max(cores/processes, 1)
	return max(min(share+1, cores), 1)
}

// workerCPUEnv returns env with the worker's GOMAXPROCS, unless the user
// set one (then every worker inherits theirs).
func workerCPUEnv(env []string, gomaxprocs int) []string {
	if userGOMAXPROCS() {
		return env
	}
	return append(env, "GOMAXPROCS="+strconv.Itoa(gomaxprocs))
}
