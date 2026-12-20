package data

import (
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
)

// Tests table their data sources by token; these turn a token into its
// plan value, failing the test on a token the plan has no value for.

func formatOf(t testing.TB, tok string) planv1.DataFormat {
	t.Helper()
	v, ok := plantoken.ParseDataFormat(tok)
	if !ok {
		t.Fatalf("no data format %q", tok)
	}
	return v
}

func modeOf(t testing.TB, tok string) planv1.SelectionMode {
	t.Helper()
	v, ok := plantoken.ParseSelectionMode(tok)
	if !ok {
		t.Fatalf("no selection mode %q", tok)
	}
	return v
}

func partitionOf(t testing.TB, tok string) planv1.PartitionRule {
	t.Helper()
	v, ok := plantoken.ParsePartitionRule(tok)
	if !ok {
		t.Fatalf("no partition rule %q", tok)
	}
	return v
}
