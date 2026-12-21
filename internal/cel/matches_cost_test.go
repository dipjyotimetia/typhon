package cel

import (
	"strings"
	"testing"
)

// Regression: slots[0].matches(<84-character UUID pattern>) failed
// validate (PF010) at the 64 KiB estimate, and failed at run time on a
// 64 KiB slot, while a 300 KB slot ran: CEL priced a match as the product
// of string and pattern sizes, which outgrows the per-byte budget. A match
// is now one pass over both, in the estimate and at run time alike.
func TestMatchesLongPatternFitsBudget(t *testing.T) {
	e, err := NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	re := `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$|^none$`
	for _, expr := range []string{`slots[0].matches("` + re + `")`, `matches(slots[0], "` + re + `")`} {
		if _, err := e.CompileSlots(expr, 1); err != nil {
			t.Fatalf("validate rejected %s: %v", expr, err)
		}
		for _, n := range []int{0, 1000, 65536, 300_000, 1 << 20} {
			if _, err := Eval(e, expr, map[string]any{"slots": []string{strings.Repeat("a", n)}}); err != nil {
				t.Fatalf("%d-byte slot: %v", n, err)
			}
		}
	}
}
