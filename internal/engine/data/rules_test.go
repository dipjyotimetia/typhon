package data

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

func TestFilterRowsPartitionRules(t *testing.T) {
	// Rows 0..5 with first columns a a b c c d: duplicates at 1 and 4.
	firsts := []string{"a", "a", "b", "c", "c", "d"}
	rows := make([]map[string]string, len(firsts))
	for i := range rows {
		rows[i] = map[string]string{"i": strconv.Itoa(i)}
	}
	ids := func(rs []map[string]string) []string {
		var out []string
		for _, r := range rs {
			out = append(out, r["i"])
		}
		return out
	}
	tests := []struct {
		name      string
		mode      string
		partition string
		shards    uint32
		want      [][]string // per shard
	}{
		{"single shard keeps all", "cycle", "", 1, [][]string{{"0", "1", "2", "3", "4", "5"}}},
		{"shard round robin", "cycle", "shard", 2, [][]string{{"0", "2", "4"}, {"1", "3", "5"}}},
		{"empty rule is shard", "sequential", "", 3, [][]string{{"0", "3"}, {"1", "4"}, {"2", "5"}}},
		{"none gives every row", "cycle", "none", 2, [][]string{{"0", "1", "2", "3", "4", "5"}, {"0", "1", "2", "3", "4", "5"}}},
		{"shared gives every row", "random", "shared", 2, [][]string{{"0", "1", "2", "3", "4", "5"}, {"0", "1", "2", "3", "4", "5"}}},
		{"unique single shard dedups", "unique", "", 1, [][]string{{"0", "2", "3", "5"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for shard := uint32(0); shard < tt.shards; shard++ {
				got := ids(filterRows(rows, firsts, tt.mode, tt.partition, shard, tt.shards))
				if !slices.Equal(got, tt.want[shard]) {
					t.Fatalf("shard %d: got %v, want %v", shard, got, tt.want[shard])
				}
			}
		})
	}
	t.Run("unique partition splits by hash, disjoint and complete", func(t *testing.T) {
		for _, mode := range []string{"unique", "cycle"} {
			partition := "unique"
			var all []string
			for shard := range uint32(3) {
				for _, id := range ids(filterRows(rows, firsts, mode, partition, shard, 3)) {
					i, _ := strconv.Atoi(id)
					if hashShard(firsts[i], 3) != shard {
						t.Fatalf("%s: row %d on shard %d, hash says %d", mode, i, shard, hashShard(firsts[i], 3))
					}
					all = append(all, id)
				}
			}
			slices.Sort(all)
			if !slices.Equal(all, []string{"0", "2", "3", "5"}) {
				t.Fatalf("%s: union %v, want each first value once", mode, all)
			}
		}
	})
	t.Run("shard id past count gets nothing on one shard", func(t *testing.T) {
		if got := filterRows(rows, firsts, "cycle", "", 1, 1); len(got) != 0 {
			t.Fatalf("got %d rows", len(got))
		}
	})
}

func TestLoadRejectsBadSources(t *testing.T) {
	dir := t.TempDir()
	csvPath := filepath.Join(dir, "a.csv")
	if err := os.WriteFile(csvPath, []byte("id\n1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		ds   *planv1.DataSource
		want string
	}{
		{"nil source", nil, "nil source 0"},
		{"unknown mode", &planv1.DataSource{Location: "a.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode(99)}, `unknown selection mode "99"`},
		{"unknown format", &planv1.DataSource{Location: "a.csv", Format: planv1.DataFormat(99)}, `unknown format "99"`},
		{"unknown partition", &planv1.DataSource{Location: "a.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, PartitionRule: planv1.PartitionRule(99)}, `unknown partition "99"`},
		{"unique with none", &planv1.DataSource{Location: "a.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode_SELECTION_MODE_UNIQUE, PartitionRule: planv1.PartitionRule_PARTITION_RULE_NONE}, "selection unique cannot use partition"},
		{"unique with shared", &planv1.DataSource{Location: "a.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode_SELECTION_MODE_UNIQUE, PartitionRule: planv1.PartitionRule_PARTITION_RULE_SHARED}, "selection unique cannot use partition"},
		{"missing file", &planv1.DataSource{Location: "nope.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV}, "no such file"},
		{"missing jsonl", &planv1.DataSource{Location: "nope.jsonl", Format: planv1.DataFormat_DATA_FORMAT_JSONL}, "no such file"},
		{"bad generator", &planv1.DataSource{Location: "range:5", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR}, "generator location"},
		{"empty generator range", &planv1.DataSource{Location: "range:5-1", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR}, "empty range 5-1"},
		{"int64-wide generator range", &planv1.DataSource{Location: "range:-9223372036854775808-9223372036854775807", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR}, "more values than an int64 counts"},
		{"generator overflow", &planv1.DataSource{Location: "range:0-99999999999999999999", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR}, "data: generator:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := &planv1.Plan{DataSources: []*planv1.DataSource{tt.ds}}
			_, err := Load(plan, dir, 0, 1, 1)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
			if !strings.HasPrefix(err.Error(), "data: ") {
				t.Fatalf("error %q lacks the package prefix", err)
			}
		})
	}
	if _, err := Load(nil, dir, 0, 1, 1); err == nil {
		t.Fatal("nil plan accepted")
	}
	missing := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "nope.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV}}}
	if _, err := Load(missing, dir, 0, 1, 1); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file error %v does not wrap os.ErrNotExist", err)
	}
}

func TestLoadSkipsMetadataAndWarns(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "one.csv"), []byte("id,name\n1,x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Hooks and allowed hosts are plan fields of their own; Load reads
	// only DataSources.
	plan := &planv1.Plan{
		Hooks:        []*planv1.Hook{{Phase: planv1.HookPhase_HOOK_PHASE_SETUP, Command: "echo"}},
		AllowedHosts: []string{"example.test"},
		DataSources: []*planv1.DataSource{
			{Location: "one.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV},
			{Location: "one.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, PartitionRule: planv1.PartitionRule_PARTITION_RULE_NONE},
			{Location: "range:1-1", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR},
		}}
	s, err := Load(plan, dir, 0, 4, 1)
	if err != nil {
		t.Fatal(err)
	}
	if s.Len() != 3 {
		t.Fatalf("Len %d, want 3 row sources", s.Len())
	}
	if got := s.Columns(0); !slices.Equal(got, []string{"id", "name"}) {
		t.Fatalf("columns %v", got)
	}
	if got := s.Columns(2); !slices.Equal(got, []string{"n"}) {
		t.Fatalf("generator columns %v", got)
	}
	if s.Columns(-1) != nil || s.Columns(3) != nil {
		t.Fatal("out-of-range Columns should be nil")
	}
	w := s.Warnings()
	if len(w) != 1 || !strings.Contains(w[0], "data source 0 (one.csv) has 1 rows for 4 shards") {
		t.Fatalf("warnings %q", w)
	}
	var nilSet *Set
	if nilSet.Len() != 0 || nilSet.Warnings() != nil || nilSet.Columns(0) != nil || nilSet.Close() != nil {
		t.Fatal("nil set accessors")
	}
	if _, err := nilSet.Next(0); err == nil {
		t.Fatal("nil set Next")
	}
	if err := nilSet.Reload(); err == nil {
		t.Fatal("nil set Reload")
	}
}

func TestSetClosedAndRange(t *testing.T) {
	plan := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "range:1-2", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR, SelectionMode: planv1.SelectionMode_SELECTION_MODE_SEQUENTIAL}}}
	s, err := Load(plan, "", 0, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, idx := range []int{-1, 1} {
		if _, err := s.Next(idx); err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Fatalf("Next(%d): %v", idx, err)
		}
	}
	for _, want := range []string{"1", "2"} {
		row, err := s.Next(0)
		if err != nil || row["n"] != want {
			t.Fatalf("got %v %v, want %s", row, err, want)
		}
	}
	if _, err := s.Next(0); !errors.Is(err, io.EOF) {
		t.Fatalf("sequential past end: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(0); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close: %v", err)
	}
	if err := s.Reload(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Reload after Close: %v", err)
	}
}

func TestParseJSONLRows(t *testing.T) {
	rows, firsts, err := parseJSONL([]byte(`{"id":1,"ok":true,"n":null,"tags":["a"],"obj":{"k":"v"},"s":"x"}` + "\n\n" + `{"id":2.5}`))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"id": "1", "ok": "true", "n": "", "tags": `["a"]`, "obj": `{"k":"v"}`, "s": "x"}
	if len(rows) != 2 || !maps.Equal(rows[0], want) || rows[1]["id"] != "2.5" {
		t.Fatalf("rows %v", rows)
	}
	if !slices.Equal(firsts, []string{"1", "2.5"}) {
		t.Fatalf("firsts %v", firsts)
	}
	for _, bad := range []string{`[1,2]`, `{"a":1`, `{"a":}`, `nope`} {
		if _, _, err := parseJSONL([]byte(bad)); err == nil || !strings.HasPrefix(err.Error(), "data: jsonl line 1: ") {
			t.Errorf("parseJSONL(%q) = %v, want a line-1 error", bad, err)
		}
	}
}

func TestParseCSVErrors(t *testing.T) {
	if _, _, err := parseCSV(nil); err == nil || !strings.Contains(err.Error(), "missing header") {
		t.Fatalf("empty csv: %v", err)
	}
	if _, _, err := parseCSV([]byte("a,b\n\"x\n")); err == nil || !strings.HasPrefix(err.Error(), "data: csv: ") {
		t.Fatalf("bad quote: %v", err)
	}
}

func TestDigest(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("a.csv", "id\n1\n")
	write("b.jsonl", `{"id":1}`)
	plan := &planv1.Plan{DataSources: []*planv1.DataSource{
		{Location: "a.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV},
		{Location: "range:1-3", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR},
		{Location: "b.jsonl", Format: planv1.DataFormat_DATA_FORMAT_JSONL},
	}}
	d1, err := Digest(plan, dir)
	if err != nil || len(d1) != 32 {
		t.Fatalf("digest %x %v", d1, err)
	}
	d2, _ := Digest(plan, dir)
	if string(d1) != string(d2) {
		t.Fatal("digest not stable")
	}
	write("a.csv", "id\n2\n")
	if d3, _ := Digest(plan, dir); string(d3) == string(d1) {
		t.Fatal("digest ignored a content change")
	}
	gen := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "range:1-3", Format: planv1.DataFormat_DATA_FORMAT_GENERATOR}}}
	if d, err := Digest(gen, dir); d != nil || err != nil {
		t.Fatalf("no file sources: %x %v", d, err)
	}
	missing := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "gone.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV}}}
	if _, err := Digest(missing, dir); !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "data: source 0: ") {
		t.Fatalf("missing file: %v", err)
	}
}

func TestLifecycleHooks(t *testing.T) {
	boom := errors.New("boom")
	var ran []string
	hook := func(name string, err error) Hook {
		return Hook{Name: name, Fn: func(context.Context) error {
			ran = append(ran, name)
			return err
		}}
	}
	t.Run("session stops on first error", func(t *testing.T) {
		ran = nil
		l := Lifecycle{SessionInit: []Hook{hook("a", nil), {Name: "nil fn"}, hook("b", boom), hook("c", nil)}}
		//lint:ignore SA1012 SessionAll treats a nil ctx as Background
		err := l.SessionAll(nil)
		if !errors.Is(err, boom) || err.Error() != "b: boom" || !slices.Equal(ran, []string{"a", "b"}) {
			t.Fatalf("err %v ran %v", err, ran)
		}
	})
	t.Run("setup honours a cancelled context", func(t *testing.T) {
		ran = nil
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := Lifecycle{Setup: []Hook{hook("a", nil)}}.SetupAll(ctx)
		if !errors.Is(err, context.Canceled) || len(ran) != 0 {
			t.Fatalf("err %v ran %v", err, ran)
		}
	})
	t.Run("teardown runs every hook and joins errors", func(t *testing.T) {
		ran = nil
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		l := Lifecycle{Teardown: []Hook{hook("a", boom), {Fn: func(context.Context) error { return io.EOF }}, hook("c", nil)}}
		err := l.TeardownAll(ctx)
		if !errors.Is(err, boom) || !errors.Is(err, io.EOF) || !slices.Equal(ran, []string{"a", "c"}) {
			t.Fatalf("err %v ran %v", err, ran)
		}
		if err.Error() != "a: boom\nEOF" {
			t.Fatalf("unnamed hook error should not be prefixed: %q", err)
		}
	})
}
