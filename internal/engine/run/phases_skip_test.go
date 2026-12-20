package run

import (
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// A reused connection reports dns, connect and tls as 0: those phases did
// not happen and get no sample. A 0 in any other phase is a real (sub-µs)
// duration and is kept, as is a nonzero connection phase.
func TestSkippedPhase(t *testing.T) {
	for _, tc := range []struct {
		phase string
		nanos int64
		skip  bool
	}{
		{opmeta.PhaseDNS, 0, true},
		{opmeta.PhaseConnect, 0, true},
		{opmeta.PhaseTLS, 0, true},
		{opmeta.PhaseConnect, 120_000, false},
		{opmeta.PhaseBlocked, 0, false},
		{opmeta.PhaseSending, 0, false},
		{opmeta.PhaseWaiting, 0, false},
		{opmeta.PhaseReceiving, 0, false},
	} {
		if got := skippedPhase(opmeta.PhaseIndex(tc.phase), tc.nanos); got != tc.skip {
			t.Errorf("skippedPhase(%s, %d) = %v, want %v", tc.phase, tc.nanos, got, tc.skip)
		}
	}
}
