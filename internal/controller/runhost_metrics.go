package controller

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"time"
)

// serveMetrics writes the Host's own gauges and, for every run it lists
// (in progress or retained), that run's controller gauges with a run
// label. The label's cardinality is bounded by --max-runs plus
// --retain-finished. It carries counts only, no worker identities or
// tokens, but it names every team's runs, so Handler serves it only to
// the admin token or HostOptions.MetricsToken.
func (h *Host) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	var b strings.Builder
	gauge := func(name, help string, v float64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", name, help, name, name, v)
	}
	h.mu.Lock()
	now := h.now()
	byPhase := map[Phase]int{}
	active := h.inProgressLocked()
	var oldest time.Duration
	for _, r := range h.queue {
		oldest = max(oldest, now.Sub(r.queuedAt))
	}
	queued := len(h.queue)
	var noMgr []Phase
	for _, r := range h.runs {
		switch {
		case !r.listed || r.mgr != nil:
		case r.state == runFinished:
			noMgr = append(noMgr, r.finalPhase)
		default:
			noMgr = append(noMgr, PhaseQueued)
		}
	}
	teams := h.teamMetricsLocked()
	memUsed, evUsed, admitted := h.memUsed, h.evUsed, h.admitted
	queuedTotal, expired, cancelled := h.queuedTotal, h.queueExpired, h.queueCancelled
	refused := make(map[string]uint64, len(h.refused))
	maps.Copy(refused, h.refused)
	h.mu.Unlock()
	for _, p := range noMgr {
		byPhase[p]++
	}
	ids := h.runIDs()
	runs := make([]*hostedRun, 0, len(ids))
	for _, id := range ids {
		if r := h.lookup(id); r != nil {
			if mgr, _ := h.view(r); mgr != nil {
				runs = append(runs, r)
				byPhase[mgr.Progress(h.now()).Phase]++
			}
		}
	}
	counter := func(name, help string, v uint64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	gauge("typhon_serve_runs_in_progress", "Runs admitted and not yet finished.", float64(active))
	gauge("typhon_serve_runs_max", "Most runs in progress at once (--max-runs).", float64(h.opts.MaxRuns))
	fmt.Fprintf(&b, "# HELP typhon_serve_runs Listed runs by phase.\n# TYPE typhon_serve_runs gauge\n")
	for _, p := range []Phase{PhaseQueued, PhaseCreated, PhaseValidated, PhaseRunning, PhasePaused, PhaseFinalizing, PhaseCompleted, PhaseAborted, PhaseFailed} {
		fmt.Fprintf(&b, "typhon_serve_runs{phase=%q} %d\n", p, byPhase[p])
	}
	gauge("typhon_serve_runs_queued", "Runs waiting in the queue for capacity.", float64(queued))
	gauge("typhon_serve_queue_max", "Most runs that may wait in the queue (--max-queued; 0 queues none).", float64(h.opts.MaxQueued))
	gauge("typhon_serve_queue_oldest_wait_seconds", "How long the longest-waiting queued run has waited (0 when none is queued).", oldest.Seconds())
	counter("typhon_serve_runs_queued_total", "Runs that were queued at submission since start.", queuedTotal)
	counter("typhon_serve_queue_expired_total", "Queued runs that reached their queue timeout since start.", expired)
	counter("typhon_serve_queue_cancelled_total", "Queued runs cancelled (CancelRun or shutdown) since start.", cancelled)
	gauge("typhon_serve_memory_budget_bytes", "Memory budget the runs in progress reserve from (--memory-budget-mib).", float64(h.opts.MemoryBudgetBytes))
	gauge("typhon_serve_memory_reserved_bytes", "Memory reserved by the runs in progress.", float64(memUsed))
	gauge("typhon_serve_evidence_budget_bytes", "Evidence budget of the runs in progress (--evidence-budget-mib; 0 is unlimited).", float64(h.opts.EvidenceBudgetBytes))
	gauge("typhon_serve_evidence_reserved_bytes", "Evidence reserved by the runs in progress (workers times the upload limit).", float64(evUsed))
	fmt.Fprintf(&b, "# HELP typhon_serve_runs_admitted_total Runs admitted since start.\n# TYPE typhon_serve_runs_admitted_total counter\ntyphon_serve_runs_admitted_total %d\n", admitted)
	fmt.Fprintf(&b, "# HELP typhon_serve_runs_refused_total Admissions refused since start, by reason.\n# TYPE typhon_serve_runs_refused_total counter\n")
	for _, reason := range []string{reasonRuns, reasonMemory, reasonEvidence, "workers", "duplicate", "plan", "invalid", "open", reasonQueueFull, reasonTeamQueueFull, reasonTeamQuota, reasonNeverFits} {
		fmt.Fprintf(&b, "typhon_serve_runs_refused_total{reason=%q} %d\n", reason, refused[reason])
	}
	writeTeamMetrics(&b, teams)
	writeRunFamilies(&b, runs)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, b.String())
}

// family is one metric family gathered from several runs' expositions.
type family struct {
	help, typ string
	samples   []string
}

// writeRunFamilies merges the runs' single-run expositions into one: each
// family's HELP and TYPE once, then its samples from every run with a
// run="<id>" label added first, so a family's samples stay together as
// the text format requires.
func writeRunFamilies(b *strings.Builder, runs []*hostedRun) {
	fams := map[string]*family{}
	var order []string
	get := func(name string) *family {
		f := fams[name]
		if f == nil {
			f = &family{}
			fams[name] = f
			order = append(order, name)
		}
		return f
	}
	for _, r := range runs {
		rec := httptest.NewRecorder()
		r.mgr.serveMetrics(rec, nil)
		label := "run=" + quoteLabel(r.id)
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			switch {
			case line == "":
			case strings.HasPrefix(line, "# HELP "):
				name, rest, _ := strings.Cut(strings.TrimPrefix(line, "# HELP "), " ")
				get(name).help = rest
			case strings.HasPrefix(line, "# TYPE "):
				name, rest, _ := strings.Cut(strings.TrimPrefix(line, "# TYPE "), " ")
				get(name).typ = rest
			case strings.HasPrefix(line, "#"):
			default:
				i := strings.IndexAny(line, "{ ")
				if i <= 0 {
					continue
				}
				name := line[:i]
				var sample string
				if line[i] == '{' {
					sample = name + "{" + label + "," + line[i+1:]
				} else {
					sample = name + "{" + label + "}" + line[i:]
				}
				f := get(name)
				f.samples = append(f.samples, sample)
			}
		}
	}
	for _, name := range order {
		f := fams[name]
		if len(f.samples) == 0 {
			continue
		}
		if f.help != "" {
			fmt.Fprintf(b, "# HELP %s %s\n", name, f.help)
		}
		if f.typ != "" {
			fmt.Fprintf(b, "# TYPE %s %s\n", name, f.typ)
		}
		for _, s := range f.samples {
			b.WriteString(s)
			b.WriteByte('\n')
		}
	}
}

// quoteLabel quotes a label value as the Prometheus text format escapes
// it: backslash, double quote and newline.
func quoteLabel(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return `"` + r.Replace(v) + `"`
}

// teamMetric is one team's usage and quota for /metrics.
type teamMetric struct {
	name  string
	usage teamUsage
	quota Quota
}

// teamMetricsLocked is the teams /metrics reports: those the quota file
// lists and those with a listed run, sorted. The team label's cardinality
// is bounded by the quota file plus --max-runs, --max-queued and
// --retain-finished.
func (h *Host) teamMetricsLocked() []teamMetric {
	usage := h.teamUsageLocked()
	names := map[string]bool{}
	for _, n := range h.quotas.teamNames() {
		names[n] = true
	}
	for _, r := range h.runs {
		if r.listed || r.state == runQueued {
			names[r.team] = true
		}
	}
	out := make([]teamMetric, 0, len(names))
	for n := range names {
		out = append(out, teamMetric{name: n, usage: usage[n], quota: h.quotas.forTeam(n)})
	}
	slices.SortFunc(out, func(a, b teamMetric) int { return strings.Compare(a.name, b.name) })
	return out
}

// writeTeamMetrics writes the per-team usage gauges, and the quota gauges
// of each limit that is set (an unset limit is unlimited and has no
// sample). Runs with no team are reported with team="".
func writeTeamMetrics(b *strings.Builder, teams []teamMetric) {
	family := func(name, help string, value func(t teamMetric) (float64, bool)) {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
		for _, t := range teams {
			if v, ok := value(t); ok {
				fmt.Fprintf(b, "%s{team=%s} %g\n", name, quoteLabel(t.name), v)
			}
		}
	}
	family("typhon_serve_team_runs_in_progress", "A team's runs admitted and not yet finished.", func(t teamMetric) (float64, bool) { return float64(t.usage.runs), true })
	family("typhon_serve_team_runs_queued", "A team's runs waiting in the queue.", func(t teamMetric) (float64, bool) { return float64(t.usage.queued), true })
	family("typhon_serve_team_workers_reserved", "Worker slots of a team's runs in progress.", func(t teamMetric) (float64, bool) { return float64(t.usage.workers), true })
	family("typhon_serve_team_memory_reserved_bytes", "Memory reserved by a team's runs in progress.", func(t teamMetric) (float64, bool) { return float64(t.usage.memory), true })
	family("typhon_serve_team_evidence_reserved_bytes", "Evidence reserved by a team's runs in progress.", func(t teamMetric) (float64, bool) { return float64(t.usage.evidence), true })
	limit := func(p *uint64) (float64, bool) {
		if p == nil {
			return 0, false
		}
		return float64(*p), true
	}
	family("typhon_serve_team_quota_max_runs", "A team's max_runs quota (absent: unlimited).", func(t teamMetric) (float64, bool) { return limit(t.quota.MaxRuns) })
	family("typhon_serve_team_quota_max_workers", "A team's max_workers quota (absent: unlimited).", func(t teamMetric) (float64, bool) { return limit(t.quota.MaxWorkers) })
	family("typhon_serve_team_quota_memory_bytes", "A team's memory_mib quota in bytes (absent: unlimited).", func(t teamMetric) (float64, bool) { return limit(t.quota.MemoryBytes) })
	family("typhon_serve_team_quota_evidence_bytes", "A team's evidence_mib quota in bytes (absent: unlimited).", func(t teamMetric) (float64, bool) { return limit(t.quota.EvidenceBytes) })
	family("typhon_serve_team_quota_max_queued", "A team's max_queued quota (absent: unlimited).", func(t teamMetric) (float64, bool) { return limit(t.quota.MaxQueued) })
	family("typhon_serve_team_quota_weight", "A team's fair-share weight.", func(t teamMetric) (float64, bool) { return t.quota.weight(), true })
}
