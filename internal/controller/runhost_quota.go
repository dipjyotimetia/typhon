package controller

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/goccy/go-yaml"
	"github.com/goccy/go-yaml/parser"
)

// Quotas are a multi-run controller's per-team limits (controller serve
// --quota-file, ADR-033). A team's runs in progress are held to its quota
// on top of the controller's own limits; a run that its team's quota could
// never admit is refused at once.
//
// The team is the label the admin-token holder sets on CreateRun. Quotas
// partition the controller's capacity between callers who are all trusted
// with the admin token; they are not a security boundary.
type Quotas struct {
	// Default applies, separately, to every team the file does not list
	// and to runs with no team. Nil leaves those unlimited.
	Default *Quota
	// Teams are the listed teams' quotas.
	Teams map[string]Quota
}

// Quota is one team's limits. A nil limit is unlimited; zero allows none.
type Quota struct {
	// MaxRuns caps the team's runs in progress.
	MaxRuns *uint64
	// MaxWorkers caps the worker slots of the team's runs in progress.
	MaxWorkers *uint64
	// MemoryBytes caps the memory the team's runs in progress reserve.
	MemoryBytes *uint64
	// EvidenceBytes caps the evidence the team's runs in progress reserve.
	EvidenceBytes *uint64
	// MaxQueued caps the team's runs waiting in the queue.
	MaxQueued *uint64
	// Weight is the team's share in fair-share dispatch: a team with
	// weight 2 gets about twice the runs in progress of a team with
	// weight 1 while both have runs waiting. Zero means 1.
	Weight float64
}

// quotaFile is the YAML shape of --quota-file.
type quotaFile struct {
	Default *quotaEntry           `yaml:"default"`
	Teams   map[string]quotaEntry `yaml:"teams"`
}

type quotaEntry struct {
	MaxRuns     *quotaCount  `yaml:"max_runs"`
	MaxWorkers  *quotaCount  `yaml:"max_workers"`
	MemoryMiB   *quotaCount  `yaml:"memory_mib"`
	EvidenceMiB *quotaCount  `yaml:"evidence_mib"`
	MaxQueued   *quotaCount  `yaml:"max_queued"`
	Weight      *quotaWeight `yaml:"weight"`
}

// quotaWeight is a weight written as a plain YAML number: a quoted "2" is
// refused rather than read as a number.
type quotaWeight struct{ v float64 }

func (w *quotaWeight) UnmarshalYAML(b []byte) error {
	s := strings.TrimSpace(string(b))
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return fmt.Errorf("weight: want a plain number, got %q", s)
	}
	w.v = v
	return nil
}

// quotaCount is a whole number of at least zero, written as a plain YAML
// integer: 1.5, "3" and -1 are refused rather than rounded or read.
type quotaCount struct{ v uint64 }

// maxQuotaCount bounds every count, so MiB converted to bytes cannot
// overflow.
const maxQuotaCount = 1 << 40

func (c *quotaCount) UnmarshalYAML(b []byte) error {
	s := strings.TrimSpace(string(b))
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v > maxQuotaCount {
		return fmt.Errorf("want a whole number from 0 to %d, got %q", uint64(maxQuotaCount), s)
	}
	c.v = v
	return nil
}

// LoadQuotas reads a quota file (see ParseQuotas).
func LoadQuotas(path string) (*Quotas, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("quota file: %w", err)
	}
	q, err := ParseQuotas(raw)
	if err != nil {
		return nil, fmt.Errorf("quota file %s: %w", path, err)
	}
	return q, nil
}

// ParseQuotas parses a quota file:
//
//	default: {max_runs: 2, max_workers: 200, memory_mib: 2048, evidence_mib: 20480, max_queued: 5}
//	teams:
//	  payments: {max_runs: 4, max_workers: 1000, weight: 2}
//	  search: {max_runs: 0}
//
// Decoding is strict: an unknown or repeated key, a limit that is not a
// whole number of at least zero, an empty (null) value, a team name that
// a run could not carry, or a weight that is not above zero is an error.
// An omitted limit is unlimited and an explicit 0 allows none.
//
// It fails closed: a file that sets no default and lists no team (empty,
// only comments, or a bare "---", as a file being rewritten may read
// when SIGHUP reloads it) is an error, not "no quotas", and so is a file
// of more than one YAML document, whose later documents would otherwise
// be ignored.
func ParseQuotas(raw []byte) (*Quotas, error) {
	ast, err := parser.ParseBytes(raw, 0)
	if err != nil {
		return nil, err
	}
	if len(ast.Docs) > 1 {
		return nil, fmt.Errorf("the file holds %d YAML documents; a quota file is one document", len(ast.Docs))
	}
	// A null value would decode as an omitted limit, which reads as
	// unlimited: refuse it, so "max_runs:" with the number forgotten never
	// lifts a limit.
	var generic map[string]any
	if err := yaml.Unmarshal(raw, &generic); err != nil {
		return nil, err
	}
	if err := checkNoNulls(generic); err != nil {
		return nil, err
	}
	var f quotaFile
	if err := yaml.UnmarshalWithOptions(raw, &f, yaml.Strict()); err != nil {
		return nil, err
	}
	if f.Default == nil && len(f.Teams) == 0 {
		return nil, errors.New("sets no default and lists no team; a quota file that limits nothing is refused (serve without --quota-file to lift every quota)")
	}
	q := &Quotas{Teams: make(map[string]Quota, len(f.Teams))}
	if f.Default != nil {
		d, err := f.Default.quota()
		if err != nil {
			return nil, fmt.Errorf("default: %w", err)
		}
		q.Default = &d
	}
	for name, e := range f.Teams {
		if name == "" || !validTeam(name) {
			return nil, fmt.Errorf("team %q: a team is 1 to 64 characters of [A-Za-z0-9._-]", name)
		}
		t, err := e.quota()
		if err != nil {
			return nil, fmt.Errorf("team %s: %w", name, err)
		}
		q.Teams[name] = t
	}
	return q, nil
}

func checkNoNulls(generic map[string]any) error {
	for k, v := range generic {
		switch k {
		case "default":
			if err := checkEntryNoNulls("default", v); err != nil {
				return err
			}
		case "teams":
			if v == nil {
				return errors.New("teams: empty value; leave the key out or list teams")
			}
			teams, ok := v.(map[string]any)
			if !ok {
				continue // the strict decode names the type error
			}
			for name, e := range teams {
				if err := checkEntryNoNulls("team "+name, e); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func checkEntryNoNulls(what string, v any) error {
	if v == nil {
		return fmt.Errorf("%s: empty value; write {} for no limits", what)
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	for k, x := range m {
		if x == nil {
			return fmt.Errorf("%s: %s has no value; leave it out for no limit", what, k)
		}
	}
	return nil
}

func (e quotaEntry) quota() (Quota, error) {
	var q Quota
	count := func(c *quotaCount, scale uint64) *uint64 {
		if c == nil {
			return nil
		}
		v := c.v * scale
		return &v
	}
	q.MaxRuns = count(e.MaxRuns, 1)
	q.MaxWorkers = count(e.MaxWorkers, 1)
	q.MemoryBytes = count(e.MemoryMiB, 1<<20)
	q.EvidenceBytes = count(e.EvidenceMiB, 1<<20)
	q.MaxQueued = count(e.MaxQueued, 1)
	q.Weight = 1
	if e.Weight != nil {
		w := e.Weight.v
		if math.IsNaN(w) || math.IsInf(w, 0) || w <= 0 || w > 1e6 {
			return Quota{}, fmt.Errorf("weight must be above 0 and at most 1000000, got %v", w)
		}
		q.Weight = w
	}
	return q, nil
}

// forTeam is the quota that holds team's runs: its listed quota, else the
// default, else none (unlimited).
func (q *Quotas) forTeam(team string) Quota {
	if q != nil {
		if t, ok := q.Teams[team]; ok && team != "" {
			return t
		}
		if q.Default != nil {
			return *q.Default
		}
	}
	return Quota{Weight: 1}
}

// teamNames are the listed teams, sorted.
func (q *Quotas) teamNames() []string {
	if q == nil {
		return nil
	}
	out := make([]string, 0, len(q.Teams))
	for name := range q.Teams {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func (q Quota) weight() float64 {
	if q.Weight <= 0 {
		return 1
	}
	return q.Weight
}

// teamUsage is what one team's runs hold: those in progress (admitting
// or active) and those queued.
type teamUsage struct {
	runs, workers    uint64
	memory, evidence uint64
	queued           uint64
}

// limitOK reports whether used+add stays within limit (nil is unlimited).
func limitOK(limit *uint64, used, add uint64) bool {
	return limit == nil || used+add <= *limit
}

// neverFits says why q could never admit a run of the given size, or "".
func (q Quota) neverFits(workers, mem, ev uint64) string {
	switch {
	case !limitOK(q.MaxRuns, 0, 1):
		return "the team may run no runs (max_runs 0)"
	case !limitOK(q.MaxWorkers, 0, workers):
		return fmt.Sprintf("the run's %d workers exceed the team's max_workers %d", workers, *q.MaxWorkers)
	case !limitOK(q.MemoryBytes, 0, mem):
		return fmt.Sprintf("the run needs %d MiB of memory and the team's memory_mib is %d", mem>>20, *q.MemoryBytes>>20)
	case !limitOK(q.EvidenceBytes, 0, ev):
		return fmt.Sprintf("the run may write %d MiB of evidence and the team's evidence_mib is %d", ev>>20, *q.EvidenceBytes>>20)
	}
	return ""
}

// blocks says why u's team cannot take one more run of the given size
// now, or "".
func (q Quota) blocks(u teamUsage, workers, mem, ev uint64) string {
	switch {
	case !limitOK(q.MaxRuns, u.runs, 1):
		return fmt.Sprintf("the team has %d runs in progress, its max_runs", u.runs)
	case !limitOK(q.MaxWorkers, u.workers, workers):
		return fmt.Sprintf("the team's runs in progress hold %d workers and the run needs %d of its max_workers %d", u.workers, workers, *q.MaxWorkers)
	case !limitOK(q.MemoryBytes, u.memory, mem):
		return fmt.Sprintf("the run needs %d MiB of the team's memory_mib %d and %d MiB are free", mem>>20, *q.MemoryBytes>>20, (*q.MemoryBytes-min(u.memory, *q.MemoryBytes))>>20)
	case !limitOK(q.EvidenceBytes, u.evidence, ev):
		return fmt.Sprintf("the run may write %d MiB of the team's evidence_mib %d and %d MiB are free", ev>>20, *q.EvidenceBytes>>20, (*q.EvidenceBytes-min(u.evidence, *q.EvidenceBytes))>>20)
	}
	return ""
}
