package data

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

func drain(t *testing.T, s *Set) []string {
	t.Helper()
	var out []string
	for {
		row, err := s.Next(0)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, row["id"])
	}
}

func TestSharedPartitionGivesEveryShardEveryRow(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ids.csv"), []byte("id\na\nb\nc\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, rule := range []string{"none", "shared"} {
		plan := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "ids.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode_SELECTION_MODE_SEQUENTIAL, PartitionRule: partitionOf(t, rule)}}}
		for shard := range uint32(3) {
			s, err := Load(plan, dir, shard, 3, 1)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(drain(t, s), ","); got != "a,b,c" {
				t.Fatalf("%s shard %d saw %s", rule, shard, got)
			}
			if w := s.Warnings(); len(w) != 0 {
				t.Fatalf("shared source warned: %v", w)
			}
		}
	}
}

func TestPartitionValidationAndFewRowsWarning(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ids.csv"), []byte("id\na\nb\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bad := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "ids.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, PartitionRule: planv1.PartitionRule(99)}}}
	if _, err := Load(bad, dir, 0, 1, 1); err == nil || !strings.Contains(err.Error(), "unknown partition") {
		t.Fatalf("bogus partition: %v", err)
	}
	uniq := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "ids.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode_SELECTION_MODE_UNIQUE, PartitionRule: planv1.PartitionRule_PARTITION_RULE_NONE}}}
	if _, err := Load(uniq, dir, 0, 2, 1); err == nil {
		t.Fatal("unique selection with a shared partition accepted")
	}
	few := &planv1.Plan{DataSources: []*planv1.DataSource{{Location: "ids.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, PartitionRule: planv1.PartitionRule_PARTITION_RULE_SHARD}}}
	s, err := Load(few, dir, 3, 4, 1)
	if err != nil {
		t.Fatal(err)
	}
	if w := s.Warnings(); len(w) != 1 || !strings.Contains(w[0], "2 rows for 4 shards") {
		t.Fatalf("warnings %v", w)
	}
	if s, _ := Load(few, dir, 0, 2, 1); len(s.Warnings()) != 0 {
		t.Fatalf("2 rows over 2 shards warned: %v", s.Warnings())
	}
}
