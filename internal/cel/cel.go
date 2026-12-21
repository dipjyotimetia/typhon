// Package cel implements the Typhon plan expression subset (ADR-006).
package cel

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/bits"
	"net/url"
	"strings"
	"time"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/checker"
	"cel.dev/cel-go/common/overloads"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/interpreter"

	"github.com/dipjyotimetia/typhon/internal/syncmap"
)

// DefaultStepBudget is the evaluation cost an expression may spend besides
// reading its inputs: the whole budget when every slot is empty.
const DefaultStepBudget uint64 = 256

// CostPerInputByte is the budget an evaluation gains per byte of its
// longest slot: 2, which is 20 passes over it at CEL's string traversal
// rate of 0.1 per byte (contains, size-bounded comparisons, sha256 and the
// encoders each cost one pass over what they read and write). A check on a
// captured response body therefore costs what the body's size makes it
// cost, instead of failing above a few kilobytes, while an expression whose
// cost grows faster than its input, or that loops, is still stopped.
const CostPerInputByte uint64 = 2

// MaxCheckedInputBytes is the largest slot size Compile checks an
// expression against: an expression it accepts stays within its budget
// for every input up to this size (1 MiB, the builtins' output cap).
const MaxCheckedInputBytes = MaxBuiltinOutputBytes

// InputBudget is the cost budget for an evaluation whose longest slot is
// longest bytes: base plus CostPerInputByte per byte.
func InputBudget(base uint64, longest int) uint64 {
	return sat(base, mulSat(CostPerInputByte, uint64(max(longest, 0))))
}

func mulSat(a, b uint64) uint64 {
	if a != 0 && a*b/a != b {
		return math.MaxUint64
	}
	return a * b
}

// ErrCostLimit matches, with errors.Is, an error from compiling or
// evaluating an expression whose cost exceeds its budget, whether the
// static estimate or the runtime tracker caught it.
var ErrCostLimit = errors.New("cel: cost limit exceeded")

// costLimitError keeps the underlying error's message and adds
// ErrCostLimit to its chain.
type costLimitError struct{ err error }

func (e costLimitError) Error() string   { return e.err.Error() }
func (e costLimitError) Unwrap() []error { return []error{e.err, ErrCostLimit} }

// Env wraps a type-checked CEL environment with Typhon builtins.
type Env struct {
	inner *cel.Env
	// progs caches compiled programs by budget and source. A plan has a
	// fixed set of expressions, so the cache stays small, and compiling
	// (parse, type-check, plan) costs far more than evaluating.
	progs *syncmap.BoundedCache[progKey, cel.Program]
}

type progKey struct {
	expr   string
	budget uint64
}

// maxCachedPrograms bounds the cache for callers that evaluate arbitrary,
// unbounded sets of expressions.
const maxCachedPrograms = 4096

func (e *Env) program(expr string, budget uint64) (cel.Program, error) {
	key := progKey{expr, budget}
	if p, ok := e.progs.Load(key); ok {
		return p, nil
	}
	ast, err := e.CompileWithBudget(expr, budget)
	if err != nil {
		return nil, err
	}
	prg, err := e.inner.Program(ast, cel.CostTracking(sizeCost{}), cel.CostLimit(budget))
	if err != nil {
		return nil, err
	}
	e.progs.Add(key, prg)
	return prg, nil
}

// NewEnv builds the fixed function library and standard CEL operators.
func NewEnv() (*Env, error) {
	str := []*cel.Type{cel.StringType}
	ints := []*cel.Type{cel.IntType, cel.IntType, cel.IntType}
	e, err := cel.NewEnv(
		cel.Variable("seed", cel.IntType),
		cel.Variable("shard", cel.IntType),
		cel.Variable("arrival_index", cel.IntType),
		cel.Variable("slots", cel.ListType(cel.StringType)),
		cel.Function("sha256",
			cel.Overload("sha256_string", str, cel.StringType, cel.UnaryBinding(sha256Fn))),
		cel.Function("hmac_sha256",
			cel.Overload("hmac_sha256_string_string", []*cel.Type{cel.StringType, cel.StringType}, cel.StringType,
				cel.BinaryBinding(hmacSHA256Fn))),
		cel.Function("base64_encode",
			cel.Overload("base64_encode_string", str, cel.StringType, cel.UnaryBinding(base64EncodeFn))),
		cel.Function("base64_decode",
			cel.Overload("base64_decode_string", str, cel.StringType, cel.UnaryBinding(base64DecodeFn))),
		cel.Function("hex_encode",
			cel.Overload("hex_encode_string", str, cel.StringType, cel.UnaryBinding(hexEncodeFn))),
		cel.Function("hex_decode",
			cel.Overload("hex_decode_string", str, cel.StringType, cel.UnaryBinding(hexDecodeFn))),
		cel.Function("url_encode",
			cel.Overload("url_encode_string", str, cel.StringType, cel.UnaryBinding(urlEncodeFn))),
		cel.Function("url_path_escape",
			cel.Overload("url_path_escape_string", str, cel.StringType, cel.UnaryBinding(urlPathEscapeFn))),
		cel.Function("format_time_unix_nano",
			cel.Overload("format_time_unix_nano_int_string", []*cel.Type{cel.IntType, cel.StringType}, cel.StringType,
				cel.BinaryBinding(formatTimeUnixNanoFn))),
		cel.Function("uuid_from_seed",
			cel.Overload("uuid_from_seed_int_int_int", ints, cel.StringType, cel.FunctionBinding(uuidFromSeedFn))),
		cel.Function("seeded_random",
			cel.Overload("seeded_random_int_int_int", ints, cel.DoubleType, cel.FunctionBinding(seededRandomFn))),
	)
	if err != nil {
		return nil, err
	}
	return &Env{inner: e, progs: syncmap.NewBoundedCache[progKey, cel.Program](maxCachedPrograms)}, nil
}

func sha256Fn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "sha256: string required")
	}
	sum := sha256.Sum256([]byte(s))
	return types.String(hex.EncodeToString(sum[:]))
}

func hmacSHA256Fn(key, msg ref.Val) ref.Val {
	k, ok1 := key.(types.String)
	m, ok2 := msg.(types.String)
	if !ok1 || !ok2 {
		return types.ValOrErr(key, "hmac_sha256: string key and message required")
	}
	mac := hmac.New(sha256.New, []byte(k))
	_, _ = mac.Write([]byte(m))
	return types.String(hex.EncodeToString(mac.Sum(nil)))
}

func base64EncodeFn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "base64_encode: string required")
	}
	if base64.StdEncoding.EncodedLen(len(s)) > MaxBuiltinOutputBytes {
		return outputTooLarge("base64_encode")
	}
	return types.String(base64.StdEncoding.EncodeToString([]byte(s)))
}

func base64DecodeFn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "base64_decode: string required")
	}
	if base64.StdEncoding.DecodedLen(len(s)) > MaxBuiltinOutputBytes {
		return outputTooLarge("base64_decode")
	}
	b, err := base64.StdEncoding.DecodeString(string(s))
	if err != nil {
		return types.NewErr("base64_decode: %v", err)
	}
	return types.String(string(b))
}

// urlEncodeFn escapes a string for a URL query value or form field
// (url.QueryEscape: a space becomes "+").
func urlEncodeFn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "url_encode: string required")
	}
	if len(s) > MaxBuiltinOutputBytes/3 {
		return outputTooLarge("url_encode")
	}
	return types.String(url.QueryEscape(string(s)))
}

// urlPathEscapeFn escapes a string for one URL path segment
// (url.PathEscape: "/" and a space become %2F and %20).
func urlPathEscapeFn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "url_path_escape: string required")
	}
	if len(s) > MaxBuiltinOutputBytes/3 {
		return outputTooLarge("url_path_escape")
	}
	return types.String(url.PathEscape(string(s)))
}

func hexEncodeFn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "hex_encode: string required")
	}
	if hex.EncodedLen(len(s)) > MaxBuiltinOutputBytes {
		return outputTooLarge("hex_encode")
	}
	return types.String(hex.EncodeToString([]byte(s)))
}

func hexDecodeFn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.ValOrErr(v, "hex_decode: string required")
	}
	if hex.DecodedLen(len(s)) > MaxBuiltinOutputBytes {
		return outputTooLarge("hex_decode")
	}
	b, err := hex.DecodeString(string(s))
	if err != nil {
		return types.NewErr("hex_decode: %v", err)
	}
	return types.String(string(b))
}

func formatTimeUnixNanoFn(ts, layout ref.Val) ref.Val {
	n, ok1 := ts.(types.Int)
	lay, ok2 := layout.(types.String)
	if !ok1 || !ok2 {
		return types.ValOrErr(ts, "format_time_unix_nano: int timestamp and string layout required")
	}
	// A Go layout expands each token by at most 2x
	// ("1" -> "12"), so bound the layout before formatting.
	if 2*len(lay) > MaxBuiltinOutputBytes {
		return outputTooLarge("format_time_unix_nano")
	}
	t := time.Unix(0, int64(n)).UTC()
	out := t.Format(string(lay))
	if len(out) > MaxBuiltinOutputBytes {
		return outputTooLarge("format_time_unix_nano")
	}
	return types.String(out)
}

// seedArgs reads the (seed, shard, arrival index) arguments of fn.
func seedArgs(fn string, args []ref.Val) (seed, shard, idx int64, errVal ref.Val) {
	if len(args) != 3 {
		return 0, 0, 0, types.NewErr("%s: expected 3 arguments", fn)
	}
	s, sOK := args[0].(types.Int)
	sh, shOK := args[1].(types.Int)
	i, iOK := args[2].(types.Int)
	if !sOK || !shOK || !iOK {
		return 0, 0, 0, types.NewErr("%s: int arguments required", fn)
	}
	return int64(s), int64(sh), int64(i), nil
}

func uuidFromSeedFn(args ...ref.Val) ref.Val {
	seed, shard, idx, errVal := seedArgs("uuid_from_seed", args)
	if errVal != nil {
		return errVal
	}
	return types.String(deterministicUUID(seed, shard, idx))
}

func seededRandomFn(args ...ref.Val) ref.Val {
	seed, shard, idx, errVal := seedArgs("seeded_random", args)
	if errVal != nil {
		return errVal
	}
	return types.Double(seededUnit(seed, shard, idx))
}

func deterministicUUID(seed, shard, arrivalIdx int64) string {
	h := fnv.New128a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(seed))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(shard))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(arrivalIdx))
	_, _ = h.Write(buf[:])
	sum := h.Sum(nil)
	// RFC 4122 variant nibble for uuid-like layout.
	sum[6] = (sum[6] & 0x0f) | 0x40
	sum[8] = (sum[8] & 0x3f) | 0x80
	hexStr := hex.EncodeToString(sum[:16])
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hexStr[0:8], hexStr[8:12], hexStr[12:16], hexStr[16:20], hexStr[20:32])
}

func seededUnit(seed, shard, arrivalIdx int64) float64 {
	h := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(seed))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(shard))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(arrivalIdx))
	_, _ = h.Write(buf[:])
	return unitFromBits(binary.LittleEndian.Uint64(h.Sum(nil)))
}

// unitFromBits maps u to [0,1). The division rounds to exactly 1.0 for the
// top 1024 values of u; those are clamped just below 1 so the range holds
// without changing any other seed's value.
func unitFromBits(u uint64) float64 {
	f := float64(u) / float64(^uint64(0))
	if f >= 1 {
		return math.Nextafter(1, 0)
	}
	return f
}

// Compile is CompileSlots for a plan with up to defaultSlotsHint slots.
func (e *Env) Compile(expr string) (*cel.Ast, error) {
	return e.CompileSlots(expr, defaultSlotsHint)
}

// defaultSlotsHint is the slot count Compile assumes.
const defaultSlotsHint = 256

// CompileSlots type-checks expr for a plan with slots slots and rejects it
// unless its estimated cost fits the budget evaluation will give it
// (InputBudget with DefaultStepBudget) for every slot size up to
// MaxCheckedInputBytes, so that an expression validate accepts does not
// fail its budget at run time. The estimate takes every slot at the size
// checked, which is the worst case for an input of that longest slot.
func (e *Env) CompileSlots(expr string, slots uint32) (*cel.Ast, error) {
	ast, issues := e.inner.Compile(expr)
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}
	// The estimate is a sum of terms that grow with the slot size (linearly,
	// or faster for an operation on two inputs) while the budget grows
	// linearly, so checking the ends and a few sizes in between finds an
	// expression that outgrows its budget anywhere in the range.
	for _, size := range [...]uint64{0, 1 << 10, 64 << 10, MaxCheckedInputBytes} {
		est, err := e.inner.EstimateCost(ast, slotHints{slots: uint64(slots), size: size})
		if err != nil {
			return nil, fmt.Errorf("cost estimate: %w", err)
		}
		if budget := InputBudget(DefaultStepBudget, int(size)); est.Max > budget {
			if size == 0 {
				return nil, costLimitError{fmt.Errorf("expression cost limit exceeded: estimated cost %d exceeds budget %d", est.Max, budget)}
			}
			return nil, costLimitError{fmt.Errorf("expression cost limit exceeded: with %d-byte variables the estimated cost %d exceeds the budget %d (%d plus %d per byte of the longest variable)", size, est.Max, budget, DefaultStepBudget, CostPerInputByte)}
		}
	}
	return ast, nil
}

// slotHints is sizeCost with every slot taken as size bytes, in a list of
// at most slots elements.
type slotHints struct {
	sizeCost
	slots, size uint64
}

// EstimateSize implements checker.CostEstimator.
func (h slotHints) EstimateSize(node checker.AstNode) *checker.SizeEstimate {
	p := node.Path()
	if len(p) == 0 || p[0] != "slots" {
		return nil
	}
	switch {
	case len(p) == 1:
		return &checker.SizeEstimate{Min: 0, Max: h.slots, Elem: &checker.SizeEstimate{Min: 0, Max: h.size}}
	case len(p) == 2 && p[1] == "@items":
		return &checker.SizeEstimate{Min: 0, Max: h.size}
	}
	return nil
}

// CompileWithBudget type-checks expr and rejects it when the minimum
// estimated evaluation cost exceeds budget. The minimum is used because
// inputs of unknown size (slots) have no useful upper bound at compile time;
// an expression whose cost is known from constants alone (for example
// nested hex_encode of a literal) is rejected here, and everything else is
// bounded at run time by the same size-aware cost model.
func (e *Env) CompileWithBudget(expr string, budget uint64) (*cel.Ast, error) {
	ast, issues := e.inner.Compile(expr)
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}
	est, err := e.inner.EstimateCost(ast, sizeCost{})
	if err != nil {
		return nil, fmt.Errorf("cost estimate: %w", err)
	}
	if est.Min > budget {
		return nil, costLimitError{fmt.Errorf("expression cost limit exceeded: estimated cost %d exceeds budget %d", est.Min, budget)}
	}
	return ast, nil
}

// Eval type-checks and evaluates expr with vars under DefaultStepBudget.
func Eval(e *Env, expr string, vars map[string]any) (any, error) {
	return e.EvalWithBudget(expr, vars, DefaultStepBudget)
}

// EvalWithBudget type-checks and evaluates expr with budget plus
// CostPerInputByte per byte of the longest slot in vars (InputBudget).
// The input part is rounded up to a power of two of bytes so that a few
// programs per expression serve every input size.
func (e *Env) EvalWithBudget(expr string, vars map[string]any, budget uint64) (any, error) {
	if l := longestSlot(vars); l > 0 {
		budget = InputBudget(budget, 1<<bits.Len(uint(l-1)))
	}
	prg, err := e.program(expr, budget)
	if err != nil {
		return nil, err
	}
	out, _, err := prg.Eval(vars)
	if err != nil {
		if cancelled, ok := errors.AsType[interpreter.EvalCancelledError](err); ok && cancelled.Cause == interpreter.CostLimitExceeded {
			return nil, costLimitError{err}
		}
		return nil, err
	}
	if types.IsError(out) {
		return nil, out.(*types.Err)
	}
	return out.Value(), nil
}

// longestSlot is the length of the longest string in vars["slots"].
func longestSlot(vars map[string]any) int {
	n := 0
	switch sl := vars["slots"].(type) {
	case []string:
		for _, v := range sl {
			n = max(n, len(v))
		}
	case []any:
		for _, v := range sl {
			if s, ok := v.(string); ok {
				n = max(n, len(s))
			}
		}
	}
	return n
}

// RandomUUID returns a random UUID v4 string (non-deterministic helper for plans).
func RandomUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	hexStr := hex.EncodeToString(b[:])
	return strings.ToLower(fmt.Sprintf("%s-%s-%s-%s-%s",
		hexStr[0:8], hexStr[8:12], hexStr[12:16], hexStr[16:20], hexStr[20:32])), nil
}

// MaxBuiltinOutputBytes caps the string any Typhon builtin may return.
// The cost budget is size-aware, but a single call still materialises its
// result before it is charged, so the cap bounds memory per call.
const MaxBuiltinOutputBytes = 1 << 20

func outputTooLarge(fn string) ref.Val {
	return types.NewErr("%s: output exceeds %d bytes", fn, MaxBuiltinOutputBytes)
}

// sizeCost charges Typhon builtins by the bytes they read and write,
// at the same per-byte rate CEL uses for string traversal. It is both the
// static estimator (compile time) and the runtime tracker, so the two agree.
type sizeCost struct{}

const byteCostFactor = 0.1 // common.StringTraversalCostFactor

func callCost(in, out uint64) uint64 {
	return 1 + uint64(math.Ceil(float64(sat(in, out))*byteCostFactor))
}

// matchCost prices a regex match: one pass over the string and the
// pattern, plus compiling the pattern (CEL's regex length factor).
func matchCost(str, pat uint64) uint64 {
	return sat(callCost(sat(str, pat), 0), uint64(math.Ceil(float64(pat)*0.25)))
}

func sat(a, b uint64) uint64 {
	if a+b < a {
		return math.MaxUint64
	}
	return a + b
}

// outSize returns the result size bounds for a builtin given its input
// size, clamped to MaxBuiltinOutputBytes for growing functions. ok is false
// for functions this estimator does not price.
func outSize(overload string, in uint64) (uint64, bool) {
	clamp := func(v uint64) uint64 {
		if v > MaxBuiltinOutputBytes {
			return MaxBuiltinOutputBytes
		}
		return v
	}
	mul := func(a, b uint64) uint64 {
		if a != 0 && a*b/b != a {
			return math.MaxUint64
		}
		return a * b
	}
	switch overload {
	case "sha256_string", "hmac_sha256_string_string":
		return 64, true
	case "uuid_from_seed_int_int_int":
		return 36, true
	case "seeded_random_int_int_int":
		return 0, true
	case "hex_encode_string":
		return clamp(mul(in, 2)), true
	case "url_encode_string", "url_path_escape_string":
		return clamp(mul(in, 3)), true
	case "hex_decode_string":
		return in / 2, true
	case "base64_encode_string":
		return clamp(mul(in/3+min(in%3, 1), 4)), true
	case "base64_decode_string":
		return in / 4 * 3, true
	case "format_time_unix_nano_int_string":
		return clamp(mul(in, 2)), true
	}
	return 0, false
}

// EstimateSize implements checker.CostEstimator; variable sizes are unknown.
func (sizeCost) EstimateSize(checker.AstNode) *checker.SizeEstimate { return nil }

// EstimateCallCost implements checker.CostEstimator.
func (sizeCost) EstimateCallCost(_, overload string, target *checker.AstNode, args []checker.AstNode) *checker.CallEstimate {
	if overload == overloads.ContainsString {
		// One pass over both strings, as strings.Contains runs, rather
		// than CEL's product of their sizes, which priced a check of a
		// body for a captured id as quadratic in the body.
		in := nodeSize(target).Add(nodeSize(&args[0]))
		return &checker.CallEstimate{Min: callCost(in.Min, 0), Max: callCost(in.Max, 0)}
	}
	if overload == overloads.MatchesString || overload == overloads.Matches {
		// Go's regexp (RE2) runs in time linear in its input: one pass
		// over the string and the pattern, plus compiling the pattern.
		// CEL's product of the two sizes outgrew the per-byte budget for
		// any pattern over about 80 characters, so validate rejected a
		// UUID check on a slot that runs in a fraction of its budget.
		str, pat := nodeSize(target), checker.SizeEstimate{}
		if target == nil || *target == nil {
			str = nodeSize(&args[0])
			if len(args) > 1 {
				pat = nodeSize(&args[1])
			}
		} else if len(args) > 0 {
			pat = nodeSize(&args[0])
		}
		return &checker.CallEstimate{Min: matchCost(str.Min, pat.Min), Max: matchCost(str.Max, pat.Max)}
	}
	if _, ok := outSize(overload, 0); !ok {
		return nil
	}
	var in checker.SizeEstimate
	for _, a := range args {
		if a.Type() == nil || (a.Type().String() != "string" && a.Type().String() != "bytes") {
			continue
		}
		if sz := a.ComputedSize(); sz != nil {
			in = in.Add(*sz)
		} else {
			in = in.Add(checker.SizeEstimate{Min: 0, Max: math.MaxUint64})
		}
	}
	outMin, _ := outSize(overload, in.Min)
	outMax, _ := outSize(overload, in.Max)
	est := &checker.CallEstimate{
		Min: callCost(in.Min, outMin), Max: callCost(in.Max, outMax),
	}
	if overload != "seeded_random_int_int_int" {
		// The encoders' minima are exact for known input, but decoders and
		// format_time may shrink; give them a zero lower bound.
		lo := outMin
		switch overload {
		case "hex_decode_string", "base64_decode_string", "format_time_unix_nano_int_string":
			lo = 0
		case "url_encode_string", "url_path_escape_string":
			// Escaping grows a string by up to 3x, but text with nothing
			// to escape comes back as it went in.
			lo = min(in.Min, outMin)
		}
		est.ResultSize = &checker.SizeEstimate{Min: lo, Max: outMax}
	}
	return est
}

// nodeSize is a string node's size estimate, unknown when not computed.
func nodeSize(n *checker.AstNode) checker.SizeEstimate {
	if n != nil && *n != nil {
		if sz := (*n).ComputedSize(); sz != nil {
			return *sz
		}
	}
	return checker.SizeEstimate{Min: 0, Max: math.MaxUint64}
}

// CallCost implements interpreter.ActualCostEstimator.
func (sizeCost) CallCost(_, overload string, args []ref.Val, result ref.Val) *uint64 {
	if overload == overloads.ContainsString {
		var in uint64
		for _, a := range args {
			if s, ok := a.(types.String); ok {
				in = sat(in, uint64(len(s)))
			}
		}
		c := callCost(in, 0)
		return &c
	}
	if overload == overloads.MatchesString || overload == overloads.Matches {
		var str, pat uint64
		if len(args) == 2 {
			if v, ok := args[0].(types.String); ok {
				str = uint64(len(v))
			}
			if v, ok := args[1].(types.String); ok {
				pat = uint64(len(v))
			}
		}
		c := matchCost(str, pat)
		return &c
	}
	if _, ok := outSize(overload, 0); !ok {
		return nil
	}
	var in, out uint64
	for _, a := range args {
		if s, ok := a.(types.String); ok {
			in = sat(in, uint64(len(s)))
		}
	}
	if s, ok := result.(types.String); ok {
		out = uint64(len(s))
	}
	c := callCost(in, out)
	return &c
}
