package run

import (
	"os"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// TestMain judges runs without Config.Gates by the default gates minus the
// generator timing gates (scheduler lag, queue wait, wake delay). Those
// read the test machine's load, not the behaviour under test: under the
// race detector with other packages' tests on the CPU, a closed-loop run's
// p99 wake delay reached 5-17 ms and made TestVirtualUsersRamp invalid
// every time. Tests of those gates pass them in Config.Gates.
func TestMain(m *testing.M) {
	defaultGates = func() map[string]verdict.Gate {
		return verdict.WithoutGeneratorTiming(verdict.DefaultGates())
	}
	os.Exit(m.Run())
}
