package cel_test

import (
	"runtime"
	"strings"
	"testing"

	tycel "github.com/dipjyotimetia/typhon/internal/cel"
)

func nestHex(n int, inner string) string {
	return strings.Repeat("hex_encode(", n) + inner + strings.Repeat(")", n)
}

// H11: 26 nested hex_encode('ab') used to build a 128 MiB string and 31
// exhausted memory; the static estimate must now reject it at compile time.
func TestCompileRejectsCostlyConstantExpression(t *testing.T) {
	env, err := tycel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{12, 26, 31, 60} {
		if _, err := env.Compile(nestHex(n, `"ab"`)); err == nil || !strings.Contains(err.Error(), "cost limit") {
			t.Fatalf("depth %d: want cost-limit compile error, got %v", n, err)
		}
	}
	// Shallow nesting stays legal.
	if _, err := env.Compile(nestHex(3, `"ab"`)); err != nil {
		t.Fatalf("depth 3: %v", err)
	}
	got, err := tycel.Eval(env, nestHex(2, `"ab"`), nil)
	if err != nil || got != "36313632" {
		t.Fatalf("got %v, %v", got, err)
	}
}

// An expression whose cost outgrows its input is rejected at compile time
// (validate and run agree), and the runtime tracker still stops it before
// memory grows.
func TestRuntimeCostIsSizeAware(t *testing.T) {
	env, err := tycel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	expr := nestHex(31, "slots[0]")
	if _, err := env.Compile(expr); err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Fatalf("compile: want cost limit, got %v", err)
	}
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = tycel.Eval(env, expr, map[string]any{"slots": []string{"ab"}})
	if err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Fatalf("want cost limit error, got %v", err)
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 8<<20 {
		t.Fatalf("evaluation allocated %d bytes before stopping", grew)
	}
	// The budget grows with the input: reading a 64 KiB input is fine,
	// and a fixed budget still bounds it.
	big := strings.Repeat("x", 64<<10)
	if _, err := tycel.Eval(env, "sha256(slots[0])", map[string]any{"slots": []string{big}}); err != nil {
		t.Fatalf("sha256 of 64 KiB under the default budget: %v", err)
	}
}

// Regression (campaign finding 9): contains() on a captured body failed at
// run time above about 6 KB while validate accepted it. Checks on 64 KiB
// bodies now compile and evaluate, and whatever Compile accepts evaluates
// within its budget at every input size up to MaxCheckedInputBytes.
func TestBodyChecksScaleWithInput(t *testing.T) {
	env, err := tycel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat(`{"id":"p-00001","name":"widget","price":9.99},`, (64<<10)/47) + `{"next":"/api/products?page=3"}`
	exprs := []string{
		`slots[0].contains("next")`,
		`slots[0].contains("next") && slots[0].contains("items") == false && size(slots[0]) > 1000`,
		`slots[0].contains(slots[1])`,
		`slots[0].startsWith("{") && slots[0].endsWith("}")`,
		`slots[0].matches("page=[0-9]+")`,
		`sha256(slots[0]) != "" && hex_encode(slots[1]) != ""`,
		`slots[0] + slots[1] == slots[1] + slots[0]`,
		`slots.exists(s, s.contains("next"))`,
	}
	for _, expr := range exprs {
		if _, err := env.CompileSlots(expr, 4); err != nil {
			t.Errorf("%s: compile: %v", expr, err)
			continue
		}
		for _, size := range []int{0, 100, 6 << 10, 64 << 10, len(body)} {
			in := body[len(body)-min(size, len(body)):]
			if _, err := tycel.Eval(env, expr, map[string]any{"slots": []string{in, "page=3", in, in}}); err != nil {
				t.Errorf("%s with a %d-byte body: %v", expr, size, err)
			}
		}
	}
	// Pathological expressions are still refused at compile time, so
	// they do not fail at run time instead.
	for _, expr := range []string{
		nestHex(12, "slots[0]"),
		`slots.all(a, slots.all(b, slots.all(c, (a + b + c).contains(a))))`,
		`[1,2,3,4,5,6,7,8,9,10].all(i, [1,2,3,4,5,6,7,8,9,10].all(j, [1,2,3,4,5,6,7,8,9,10].all(k, slots[0].contains(slots[1]))))`,
	} {
		if _, err := env.CompileSlots(expr, 4); err == nil || !strings.Contains(err.Error(), "cost limit") {
			t.Errorf("%s: want a cost-limit compile error, got %v", expr, err)
		}
	}
}

// Each builtin's output is capped even when the budget would allow more.
func TestBuiltinOutputCap(t *testing.T) {
	env, err := tycel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	huge := uint64(1) << 40
	for fn, n := range map[string]int{"hex_encode": tycel.MaxBuiltinOutputBytes/2 + 1, "base64_encode": tycel.MaxBuiltinOutputBytes/4*3 + 3} {
		in := strings.Repeat("a", n)
		_, err := env.EvalWithBudget(fn+"(slots[0])", map[string]any{"slots": []string{in}}, huge)
		if err == nil || !strings.Contains(err.Error(), "output exceeds") {
			t.Fatalf("%s: want output cap error, got %v", fn, err)
		}
	}
	lay := strings.Repeat("1", tycel.MaxBuiltinOutputBytes/2+1)
	if _, err := env.EvalWithBudget("format_time_unix_nano(0, slots[0])", map[string]any{"slots": []string{lay}}, huge); err == nil || !strings.Contains(err.Error(), "output exceeds") {
		t.Fatalf("format_time: want output cap error, got %v", err)
	}
	// Just under the cap still works.
	ok := strings.Repeat("a", tycel.MaxBuiltinOutputBytes/2)
	if _, err := env.EvalWithBudget("hex_encode(slots[0])", map[string]any{"slots": []string{ok}}, huge); err != nil {
		t.Fatalf("under cap: %v", err)
	}
}
