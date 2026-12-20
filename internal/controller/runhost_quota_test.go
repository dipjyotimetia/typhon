package controller

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/pbtime"
)

func TestParseQuotas(t *testing.T) {
	q, err := ParseQuotas([]byte(`
default: {max_runs: 2, max_workers: 200, memory_mib: 2048, evidence_mib: 20480, max_queued: 5}
teams:
  payments: {max_runs: 4, max_workers: 1000, weight: 2}
  search: {max_runs: 0}
`))
	if err != nil {
		t.Fatal(err)
	}
	d := q.forTeam("unlisted")
	if *d.MaxRuns != 2 || *d.MaxWorkers != 200 || *d.MemoryBytes != 2048<<20 || *d.EvidenceBytes != 20480<<20 || *d.MaxQueued != 5 || d.Weight != 1 {
		t.Fatalf("default %+v", d)
	}
	if q.forTeam("") != d {
		t.Fatal("a run with no team does not take the default")
	}
	p := q.forTeam("payments")
	if *p.MaxRuns != 4 || *p.MaxWorkers != 1000 || p.MemoryBytes != nil || p.MaxQueued != nil || p.Weight != 2 {
		t.Fatalf("payments %+v (an omitted limit is unlimited, not the default)", p)
	}
	if s := q.forTeam("search"); *s.MaxRuns != 0 || s.neverFits(1, 1, 1) == "" {
		t.Fatalf("search %+v", s)
	}
	if got := q.teamNames(); strings.Join(got, ",") != "payments,search" {
		t.Fatalf("teams %v", got)
	}
	if u := (&Quotas{}).forTeam("x"); u.MaxRuns != nil || u.weight() != 1 {
		t.Fatalf("no quota %+v", u)
	}
	for _, bad := range []string{
		// Q3: fail closed. A file that limits nothing (as a file being
		// rewritten may read at a SIGHUP) would lift every quota; a
		// second document would be ignored; a quoted weight is a string.
		"",
		"# only a comment\n",
		"---\n",
		"teams: {}\n",
		"default: {max_runs: 1}\n---\nteams:\n  a: {max_runs: 0}\n",
		"default: {max_runs: 1}\n---\n",
		"teams:\n  a: {weight: \"2\"}\n",
		"teams:\n  a: {weight: '2'}\n",
		"teams:\n  a: {max_run: 1}\n",
		"defaults: {max_runs: 1}\n",
		"teams:\n  a: {max_runs: 1.5}\n",
		"teams:\n  a: {max_runs: -1}\n",
		"teams:\n  a: {max_runs: '2'}\n",
		"teams:\n  a: {max_runs: }\n",
		"teams:\n  a:\n",
		"default:\n",
		"teams:\n",
		"teams:\n  a: {weight: 0}\n",
		"teams:\n  a: {weight: -1}\n",
		"teams:\n  a: {weight: .nan}\n",
		"teams:\n  a: {max_runs: 1}\n  a: {max_runs: 2}\n",
		"teams:\n  'bad team': {max_runs: 1}\n",
		"teams:\n  a: {memory_mib: 99999999999999999999}\n",
		"teams: [a, b]\n",
	} {
		if _, err := ParseQuotas([]byte(bad)); err == nil {
			t.Errorf("parsed %q", bad)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "quotas.yaml")
	if _, err := LoadQuotas(path); err == nil {
		t.Fatal("loaded a missing file")
	}
	// A document start marker alone is fine, and a plain weight is read.
	if q, err := ParseQuotas([]byte("---\nteams:\n  a: {weight: 2.5}\n")); err != nil || q.Teams["a"].Weight != 2.5 {
		t.Fatalf("one document %+v %v", q, err)
	}
	if err := os.WriteFile(path, []byte("teams:\n  a: {max_runs: 1}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if q, err := LoadQuotas(path); err != nil || *q.Teams["a"].MaxRuns != 1 {
		t.Fatalf("load %+v %v", q, err)
	}
}

// SetQuotas: a raised quota admits a queued run; a lowered one never
// touches a run in progress and ends a queued run it could never admit.
func TestHostSetQuotas(t *testing.T) {
	zero, one := uint64(0), uint64(1)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 4
		o.MaxQueued = 4
		o.Quotas = &Quotas{Teams: map[string]Quota{"a": {MaxRuns: &one, Weight: 1}}}
	})
	h := th.h
	mustCreate(t, h, queueReq("a1", "a", 1))
	mustCreate(t, h, queueReq("a2", "a", 1))
	mustCreate(t, h, queueReq("b1", "b", 1))
	mustCreate(t, h, queueReq("b2", "b", 1))
	if s := runSummary(t, h, "a2"); s.GetQueueReason() != reasonTeamQuota {
		t.Fatalf("a2 %+v", s)
	}
	// Team b may run none from now: its runs in progress go on, nothing
	// of b that is queued could ever be admitted. Team a gets two.
	two := uint64(2)
	h.SetQuotas(&Quotas{Teams: map[string]Quota{"a": {MaxRuns: &two, Weight: 1}, "b": {MaxRuns: &zero, Weight: 1}}})
	waitAdmitted(t, h, "a2")
	for _, id := range []string{"b1", "b2"} {
		if s := runSummary(t, h, id); s.GetPhase() == PhaseQueued.proto() || s.GetPhase() == PhaseAborted.proto() {
			t.Fatalf("%s, in progress, was touched by the new quotas: %+v", id, s)
		}
	}
	mustCreate(t, h, queueReq("a3", "a", 1))
	if s := runSummary(t, h, "a3"); s.GetPhase() != PhaseQueued.proto() {
		t.Fatalf("a3 %+v", s)
	}
	h.SetQuotas(&Quotas{Teams: map[string]Quota{"a": {MaxRuns: &zero, Weight: 1}}})
	s := runSummary(t, h, "a3")
	if s.GetPhase() != PhaseAborted.proto() || !strings.Contains(s.GetErrorMessage(), "quotas reloaded") || !strings.Contains(s.GetErrorMessage(), "max_runs 0") {
		t.Fatalf("a3 after its team's quota went to 0: %+v", s)
	}
	if s := runSummary(t, h, "a1"); s.GetPhase() == PhaseAborted.proto() {
		t.Fatalf("a1, in progress, was aborted by a quota change: %+v", s)
	}
}

// Team gauges and queue gauges on /metrics.
func TestHostQueueMetrics(t *testing.T) {
	two := uint64(2)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 1
		o.MaxQueued = 3
		o.Quotas = &Quotas{Teams: map[string]Quota{"listed": {MaxRuns: &two, Weight: 3}}}
	})
	submit(t, th, "alpha", 2)
	submit(t, th, "beta", 1)
	body := getBody(t, th.addr+"/metrics", IssueToken(hostAdminSecret, RoleOperator, "admin"))
	for _, want := range []string{
		`typhon_serve_runs{phase="queued"} 1`,
		"typhon_serve_runs_queued 1",
		"typhon_serve_queue_max 3",
		"# TYPE typhon_serve_queue_oldest_wait_seconds gauge",
		"typhon_serve_runs_queued_total 1",
		"typhon_serve_queue_expired_total 0",
		"typhon_serve_queue_cancelled_total 0",
		`typhon_serve_runs_refused_total{reason="queue_full"} 0`,
		`typhon_serve_runs_refused_total{reason="never_fits"} 0`,
		`typhon_serve_team_runs_in_progress{team="team-alpha"} 1`,
		`typhon_serve_team_workers_reserved{team="team-alpha"} 2`,
		`typhon_serve_team_runs_queued{team="team-beta"} 1`,
		`typhon_serve_team_runs_in_progress{team="listed"} 0`,
		`typhon_serve_team_quota_max_runs{team="listed"} 2`,
		`typhon_serve_team_quota_weight{team="listed"} 3`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics lack %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, `typhon_serve_team_quota_max_runs{team="team-alpha"}`) {
		t.Fatalf("an unlimited team has a quota sample:\n%s", body)
	}
	// The run label covers opened runs only: the queued one has no
	// controller gauges.
	if strings.Contains(body, `typhon_controller_slots{run="beta"}`) {
		t.Fatalf("a queued run has controller gauges:\n%s", body)
	}
}

// Submissions, cancels, reloads, the janitor and readers race on one Host
// (go test -race, make test-race).
func TestHostQueueRace(t *testing.T) {
	one := uint64(1)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 2
		o.MaxQueued = 8
		o.Quotas = &Quotas{Teams: map[string]Quota{"t0": {MaxRuns: &one, Weight: 2}}}
	})
	h := th.h
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := range 6 {
				req := queueReq(fmt.Sprintf("r%d", g), fmt.Sprintf("t%d", i%3), 1)
				req.RegisterTimeout = pbtime.Duration(50 * time.Millisecond)
				res, err := h.CreateRun(req)
				if err != nil {
					continue
				}
				if i%2 == 0 {
					if r := h.lookup(res.GetRunId()); r != nil && !h.cancelQueued(r) {
						h.cancelRun(r)
					}
				}
			}
		})
	}
	wg.Go(func() {
		for range 20 {
			h.SetQuotas(&Quotas{Teams: map[string]Quota{"t1": {MaxRuns: &one, Weight: 1}}})
			h.settle()
			_ = h.listRuns()
			_ = getBody(t, th.addr+"/metrics", IssueToken(hostAdminSecret, RoleOperator, "admin"))
			time.Sleep(5 * time.Millisecond)
		}
	})
	wg.Wait()
	// Everything ends: queued runs leave as capacity frees up, runs
	// abort at their short register timeout.
	deadline := time.Now().Add(30 * time.Second)
	for {
		h.settle()
		h.mu.Lock()
		n, active, mem := len(h.queue), h.inProgressLocked(), h.memUsed
		h.mu.Unlock()
		if n == 0 && active == 0 {
			if mem != 0 {
				t.Fatalf("memory still reserved: %d", mem)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %d in progress %d", n, active)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, s := range h.listRuns().GetRuns() {
		if s.GetFinishTime() == nil {
			t.Fatalf("run not finished: %+v", s)
		}
		if s.GetPhase() == PhaseQueued.proto() {
			t.Fatalf("finished run listed as queued: %+v", s)
		}
	}
}

// The quota file the guide shows parses.
func TestGuideQuotaExampleParses(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "guide.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, after, ok := strings.Cut(string(raw), "`--quota-file` holds per-team quotas")
	if !ok {
		t.Fatal("the guide has no quota file section")
	}
	_, block, ok := strings.Cut(after, "```yaml\n")
	if !ok {
		t.Fatal("the guide's quota section has no yaml block")
	}
	block, _, _ = strings.Cut(block, "```")
	q, err := ParseQuotas([]byte(block))
	if err != nil {
		t.Fatalf("the guide's quota file: %v", err)
	}
	if q.Default == nil || len(q.Teams) != 2 {
		t.Fatalf("parsed %+v", q)
	}
}
