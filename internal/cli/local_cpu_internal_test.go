package cli

import (
	"slices"
	"testing"
)

// Local workers share the cores instead of each sizing its runtime for
// all of them, and never get less than one. The timing thread's P is
// added by the scheduler while it runs, not here.
func TestWorkerGOMAXPROCS(t *testing.T) {
	for _, c := range []struct{ cores, procs, want int }{
		{3, 3, 1},  // the campaign's H3: 6 Ps on 3 cores with the timing Ps, not 9
		{8, 8, 1},  // the default, one process per core
		{4, 2, 2},  // the share
		{16, 3, 5}, // one core left over
		{4, 1, 4},  // one process: all the cores, as typhon run
		{1, 1, 1},
		{1, 4, 1}, // more processes than cores: one each (local warns)
		{2, 0, 2}, // only remote slots: nothing starts, but no panic
	} {
		if got := workerGOMAXPROCS(c.cores, c.procs); got != c.want {
			t.Errorf("workerGOMAXPROCS(%d cores, %d processes) = %d, want %d", c.cores, c.procs, got, c.want)
		}
	}
}

// A GOMAXPROCS the user set is passed to every worker as is.
func TestWorkerCPUEnvKeepsUserSetting(t *testing.T) {
	t.Setenv("GOMAXPROCS", "")
	if got := workerCPUEnv([]string{"A=1"}, 2); !slices.Equal(got, []string{"A=1", "GOMAXPROCS=2"}) {
		t.Fatalf("no user setting: %v", got)
	}
	t.Setenv("GOMAXPROCS", "5")
	if got := workerCPUEnv([]string{"A=1", "GOMAXPROCS=5"}, 2); !slices.Equal(got, []string{"A=1", "GOMAXPROCS=5"}) {
		t.Fatalf("user setting overridden: %v", got)
	}
	if usableCores() < 1 {
		t.Fatal("usableCores below 1")
	}
}
