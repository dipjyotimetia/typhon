package compiler

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"slices"
)

func TestInvalidFixtures(t *testing.T) {
	dir := filepath.Join("testdata", "invalid")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	wantCodes := map[string]bool{
		"PF001": true, "PF002": true, "PF003": true, "PF004": true, "PF005": true,
		"PF006": true, "PF007": true, "PF008": true, "PF009": true, "PF010": true,
		"PF011": true, "PF014": true, "PF015": true, "PF016": true, "PF018": true,
	}
	seen := map[string]bool{}
	count := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		line := ""
		if before, _, ok := bytes.Cut(body, []byte{'\n'}); ok {
			line = string(before)
		} else {
			line = string(body)
		}
		line = strings.TrimSpace(strings.TrimPrefix(line, "\ufeff"))
		if !strings.HasPrefix(line, "# expect:") {
			continue
		}
		code := strings.TrimSpace(strings.TrimPrefix(line, "# expect:"))
		count++
		seen[code] = true
		t.Run(e.Name(), func(t *testing.T) {
			_, diags, err := Compile([]string{path}, Options{})
			if err == nil {
				t.Fatal("expected compile error")
			}
			if len(diags) != 1 {
				t.Fatalf("got %d diagnostics, want 1: %+v", len(diags), diags)
			}
			if diags[0].Code != code {
				t.Fatalf("code %s want %s (%s)", diags[0].Code, code, diags[0].Error())
			}
			if diags[0].File == "" || diags[0].Line <= 0 || diags[0].Column <= 0 || diags[0].Field == "" {
				t.Fatalf("incomplete diagnostic: %+v", diags[0])
			}
			if !strings.HasPrefix(diags[0].Error(), code+": ") {
				t.Fatal(diags[0].Error())
			}
		})
	}
	if count < 60 {
		t.Fatalf("expected at least 60 invalid fixtures, got %d", count)
	}
	for code := range wantCodes {
		if !seen[code] {
			t.Errorf("no fixture for %s", code)
		}
	}
}

func TestBrowse(t *testing.T) {
	path := filepath.Join("testdata", "valid", "browse.yaml")
	p1, d1, err := Compile([]string{path}, Options{})
	if err != nil || len(d1) > 0 {
		t.Fatalf("compile: %v %v", err, d1)
	}
	p2, _, err := Compile([]string{path}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	h1, err := canonical.DigestHex(p1)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := canonical.DigestHex(p2)
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatalf("digests differ %s %s", h1, h2)
	}
	sum, err := canonical.Digest(p1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p1.Header.ContentDigest, sum[:]) || len(p1.Header.ContentDigest) != 32 {
		t.Fatalf("content digest len %d", len(p1.Header.ContentDigest))
	}
	if p1.Header.ContractVersion != "1.0.0" || p1.Header.Name != "browse" || p1.Header.Seed != 1 {
		t.Fatalf("header %+v", p1.Header)
	}
	if p1.Header.HardEndOffsetNano != 30_000_000_000 {
		t.Fatalf("hardEnd %d", p1.Header.HardEndOffsetNano)
	}
	if len(p1.Scenarios) != 1 {
		t.Fatalf("scenarios %d", len(p1.Scenarios))
	}
	sc := p1.Scenarios[0]
	if sc.WorkloadModel != "constant:10/s,weight=3" || sc.OverloadPolicy != planv1.OverloadPolicy_OVERLOAD_POLICY_DROP {
		t.Fatalf("scenario %+v", sc)
	}
	if sc.VariableSlotCount != 4 || sc.InFlightCeiling != 64 || sc.EntryStepIndex != 0 {
		t.Fatalf("scenario slots %+v", sc)
	}
	if strings.Join(sc.Phases, ",") != "warmup,steady" {
		t.Fatalf("phases %v", sc.Phases)
	}
	if len(p1.SourceMap) != len(p1.Steps) || len(p1.Steps) == 0 {
		t.Fatalf("source map %d steps %d", len(p1.SourceMap), len(p1.Steps))
	}
	for _, e := range p1.SourceMap {
		if e.Line == 0 || e.Column == 0 || e.File == "" {
			t.Fatalf("source map entry %+v", e)
		}
	}
	var lit, slot bool
	for _, tmpl := range p1.Templates {
		hasLit, hasSlot := false, false
		for _, seg := range tmpl.Segments {
			if len(seg.GetLiteral()) > 0 {
				hasLit = true
			}
			if _, ok := seg.Part.(*planv1.TemplateSegment_Slot); ok {
				hasSlot = true
			}
		}
		if hasLit && hasSlot {
			lit, slot = true, true
		}
	}
	if !lit || !slot {
		t.Fatal("expected a template with a literal segment and a slot segment")
	}
	rewritten := false
	for _, e := range p1.Expressions {
		if strings.Contains(e.Cel, "slots[0]") && !strings.Contains(e.Cel, "slot0") {
			rewritten = true
		}
	}
	if !rewritten {
		t.Fatalf("expressions not rewritten: %+v", p1.Expressions)
	}
	raw, err := protojson.Marshal(p1)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("API_TOKEN")) || bytes.Contains(raw, []byte("secret://")) {
		t.Fatalf("secret leaked into plan: %s", raw)
	}
	wantDS := []*planv1.DataSource{
		{Location: "data/users.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode_SELECTION_MODE_SEQUENTIAL, PartitionRule: planv1.PartitionRule_PARTITION_RULE_SHARD},
	}
	wantHooks := []*planv1.Hook{
		{Phase: planv1.HookPhase_HOOK_PHASE_SETUP, Command: "echo setup"},
		{Phase: planv1.HookPhase_HOOK_PHASE_TEARDOWN, Command: "echo teardown"},
	}
	if len(p1.Hooks) != len(wantHooks) {
		t.Fatalf("hooks %d", len(p1.Hooks))
	}
	for i, want := range wantHooks {
		if !proto.Equal(p1.Hooks[i], want) {
			t.Fatalf("hook %d got %v want %v", i, p1.Hooks[i], want)
		}
	}
	if !slices.Equal(p1.AllowedHosts, []string{"example.test"}) {
		t.Fatalf("allowed hosts %v", p1.AllowedHosts)
	}
	if len(p1.DataSources) != len(wantDS) {
		t.Fatalf("data sources %d", len(p1.DataSources))
	}
	for i, want := range wantDS {
		got := p1.DataSources[i]
		if got.GetLocation() != want.GetLocation() || got.GetFormat() != want.GetFormat() || got.GetSelectionMode() != want.GetSelectionMode() || got.GetPartitionRule() != want.GetPartitionRule() {
			t.Fatalf("data source %d got %s/%s want %s/%s", i, got.GetLocation(), got.GetFormat(), want.GetLocation(), want.GetFormat())
		}
	}

	p3, _, err := Compile([]string{"browse.yaml"}, Options{BaseDir: filepath.Join("testdata", "valid")})
	if err != nil {
		t.Fatal(err)
	}
	h3, err := canonical.DigestHex(p3)
	if err != nil {
		t.Fatal(err)
	}
	if h3 != h1 {
		t.Fatalf("BaseDir digest %s want %s", h3, h1)
	}
}

func TestControlAndMerge(t *testing.T) {
	plan, diags, err := Compile([]string{filepath.Join("testdata", "valid", "control.yaml")}, Options{})
	if err != nil || len(diags) > 0 {
		t.Fatalf("control: %v %v", err, diags)
	}
	if len(plan.Scenarios) != 6 {
		t.Fatalf("scenarios %d", len(plan.Scenarios))
	}
	var fork *planv1.Step
	for _, st := range plan.Steps {
		if st.Opcode == planv1.Opcode_OPCODE_FORK {
			fork = st
		}
	}
	if fork == nil || !fork.FailOnBranchFailure {
		t.Fatalf("fork %+v", fork)
	}
	found := false
	for _, e := range plan.Expressions {
		if e.Cel == "slots[0] != 'slot9'" || e.Cel == `slots[0] != 'slot9'` {
			found = true
		}
		if strings.Contains(e.Cel, "sha256(slots[0])") && strings.Contains(e.Cel, "slot0") {
			t.Fatalf("slot0 not rewritten: %s", e.Cel)
		}
	}
	if !found {
		t.Fatalf("missing rewritten string compare: %+v", plan.Expressions)
	}

	inc, diags, err := Compile([]string{filepath.Join("testdata", "valid", "include", "main.yaml")}, Options{})
	if err != nil || len(diags) > 0 {
		t.Fatalf("include: %v %v", err, diags)
	}
	if inc.Header.Name != "main" || inc.Header.Seed != 7 {
		t.Fatalf("include header %+v", inc.Header)
	}
	if len(inc.Scenarios) != 1 || inc.Scenarios[0].WorkloadModel != "constant:1/s" {
		t.Fatalf("include scenarios %+v", inc.Scenarios)
	}
	sawPart := false
	for _, e := range inc.SourceMap {
		if strings.Contains(e.File, "part.yaml") {
			sawPart = true
		}
	}
	if !sawPart {
		t.Fatalf("source map missing include file: %+v", inc.SourceMap)
	}

	over, diags, err := Compile([]string{
		filepath.Join("testdata", "valid", "overlay", "base.yaml"),
		filepath.Join("testdata", "valid", "overlay", "over.yaml"),
	}, Options{})
	if err != nil || len(diags) > 0 {
		t.Fatalf("overlay: %v %v", err, diags)
	}
	if over.Header.Name != "over" || over.Header.Seed != 1 {
		t.Fatalf("overlay header %+v", over.Header)
	}
	if len(over.Scenarios) != 1 {
		t.Fatalf("overlay dropped scenarios")
	}
	gotHooks := map[string]string{}
	var allow string
	for _, h := range over.Hooks {
		gotHooks[plantoken.HookPhaseToken(h.Phase)] = h.Command
	}
	for _, h := range over.AllowedHosts {
		allow = h
	}
	if gotHooks["setup"] != "echo a" || gotHooks["teardown"] != "echo b" {
		t.Fatalf("hooks %+v", over.Hooks)
	}
	if allow != "b.test" {
		t.Fatalf("allow %q", allow)
	}
}

func TestValidateCompileSameCode(t *testing.T) {
	path := filepath.Join("testdata", "invalid", "pf010_01_sha.yaml")
	diags, err := Validate([]string{path}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, cdiags, cerr := Compile([]string{path}, Options{})
	if cerr == nil {
		t.Fatal("expected compile error")
	}
	if len(diags) != 1 || len(cdiags) != 1 || diags[0].Code != cdiags[0].Code {
		t.Fatalf("validate %+v compile %+v", diags, cdiags)
	}
}

func TestLoadPlanJSONFixtures(t *testing.T) {
	dir := filepath.Join("..", "..", "conformance", "plan", "fixtures")
	manifestRaw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var entries []struct {
		File   string `json:"file"`
		Digest string `json:"digest"`
	}
	if err := json.Unmarshal(manifestRaw, &entries); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for _, e := range entries {
		want[e.File] = e.Digest
	}
	matches, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, path := range matches {
		base := filepath.Base(path)
		if base == "manifest.json" {
			continue
		}
		n++
		digest, ok := want[base]
		if !ok {
			t.Fatalf("no manifest digest for %s", base)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := LoadPlanJSON(body)
		if err != nil {
			t.Fatalf("%s: %v", base, err)
		}
		got, err := canonical.DigestHex(plan)
		if err != nil {
			t.Fatal(err)
		}
		if got != digest {
			t.Fatalf("%s digest %s want %s", base, got, digest)
		}
		if len(plan.Header.GetContentDigest()) != 32 {
			t.Fatalf("%s digest len %d", base, len(plan.Header.GetContentDigest()))
		}
	}
	if n < 30 {
		t.Fatalf("loaded %d fixtures", n)
	}
}

func TestMissingFile(t *testing.T) {
	_, err := Validate([]string{filepath.Join("testdata", "no-such.yaml")}, Options{})
	if err == nil {
		t.Fatal("expected I/O error")
	}
	_, _, err = Compile([]string{filepath.Join("testdata", "no-such.yaml")}, Options{})
	if err == nil {
		t.Fatal("expected I/O error")
	}
}

func TestUnknownAdapterRejected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "scenario.yaml")
	body := []byte("name: t\nseed: 1\ncapabilities:\n  - adapter: http\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - op: orders-db\n        kind: query\n        url: https://example.test/\n      - end: true\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	_, diags, err := Compile([]string{path}, Options{})
	if err == nil && len(diags) == 0 {
		t.Fatal("expected unknown adapter diagnostic")
	}
	found := false
	for _, d := range diags {
		if strings.Contains(d.Error(), "unknown adapter") {
			found = true
		}
	}
	if !found {
		t.Fatalf("diags %v err %v", diags, err)
	}
}

func TestIncludeCannotEscapeRoot(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside.yaml")
	if err := os.WriteFile(outside, []byte("name: leaked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "scenario")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "scenario.yaml")
	body := []byte("name: t\nincludes: [\"../outside.yaml\"]\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - end: true\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	_, diags, err := Compile([]string{path}, Options{})
	if err == nil && len(diags) == 0 {
		t.Fatal("expected include escape diagnostic")
	}
	found := false
	for _, d := range diags {
		if strings.Contains(d.Error(), "escapes") {
			found = true
		}
	}
	if !found {
		t.Fatalf("diags %v err %v", diags, err)
	}
}

func TestIncludeSymlinkCannotEscapeRoot(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside.yaml")
	if err := os.WriteFile(outside, []byte("name: leaked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "scenario")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link.yaml")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	path := filepath.Join(root, "scenario.yaml")
	body := []byte("name: t\nincludes: [\"link.yaml\"]\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - end: true\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	_, diags, err := Compile([]string{path}, Options{})
	found := false
	for _, d := range diags {
		if strings.Contains(d.Error(), "escapes the scenario root") {
			found = true
		}
	}
	if !found {
		t.Fatalf("symlinked include outside the root was not rejected: diags %v err %v", diags, err)
	}
}

func TestIncludeSymlinkInsideRootIsAllowed(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "parts"), 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "parts", "base.yaml")
	if err := os.WriteFile(target, []byte("seed: 7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("parts", "base.yaml"), filepath.Join(root, "link.yaml")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	path := filepath.Join(root, "scenario.yaml")
	body := []byte("name: t\nincludes: [\"link.yaml\"]\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - end: true\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, diags, err := Compile([]string{path}, Options{}); err != nil || len(diags) != 0 {
		t.Fatalf("diags %v err %v", diags, err)
	}
}

func TestHardEndDurationKeepsDigestStable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "scenario.yaml")
	body := []byte("name: t\nseed: 1\nhardEnd: 30s\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - end: true\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	a, _, err := Compile([]string{path}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := Compile([]string{path}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if a.GetHeader().GetHardEndOffsetNano() != int64(30*1e9) {
		t.Fatalf("hard end %d", a.GetHeader().GetHardEndOffsetNano())
	}
	da, err := canonical.DigestHex(a)
	if err != nil {
		t.Fatal(err)
	}
	db, err := canonical.DigestHex(b)
	if err != nil {
		t.Fatal(err)
	}
	if da != db {
		t.Fatalf("digest changed %s %s", da, db)
	}
}

func TestVisitReportsEveryFileRead(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "common"), 0o755); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(dir, "scenario.yaml")
	inc := filepath.Join(dir, "common", "seed.yaml")
	if err := os.WriteFile(inc, []byte("seed: 7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	body := []byte("name: t\nincludes: [\"common/seed.yaml\"]\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - end: true\n")
	if err := os.WriteFile(base, body, 0o644); err != nil {
		t.Fatal(err)
	}
	var seen []string
	if _, _, err := Compile([]string{base}, Options{Visit: func(p string) { seen = append(seen, p) }}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != base || seen[1] != inc {
		t.Fatalf("visited %v", seen)
	}
}

// The engine's own adapters need no capabilities entry: the first op on
// one adds it, after an implicit http at index 0.
func TestBuiltinAdaptersAreImplicit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "scenario.yaml")
	body := []byte("name: t\nseed: 1\nhardEnd: 5s\nscenarios:\n  - name: s\n    workload: closed:1\n    steps:\n      - {name: p, op: kafka, kind: produce, payload: {topic: t}}\n      - {name: g, op: http, kind: get, url: 'https://example.test/'}\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := Compile([]string{path}, Options{})
	if err != nil {
		t.Fatal(err, diags)
	}
	var got []string
	for _, c := range plan.GetCapabilities() {
		got = append(got, c.GetAdapter())
	}
	if strings.Join(got, ",") != "http,kafka" || plan.GetSteps()[0].GetCapabilityIndex() != 1 || plan.GetSteps()[1].GetCapabilityIndex() != 0 {
		t.Fatalf("capabilities %v, adapter ids %d %d", got, plan.GetSteps()[0].GetCapabilityIndex(), plan.GetSteps()[1].GetCapabilityIndex())
	}
}
