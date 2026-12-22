package mockserver

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

// maxWorkflows bounds the workflows kept; the oldest are forgotten first.
const maxWorkflows = 100_000

type workflow struct {
	ID         string    `json:"workflowId"`
	RunID      string    `json:"runId"`
	Type       string    `json:"workflowType"`
	Status     string    `json:"status"`
	Signals    int       `json:"signals"`
	LastSignal string    `json:"lastSignal,omitempty"`
	Started    time.Time `json:"startedAt"`
	// endAt and fails are the run's drawn end, with the temporal section.
	endAt time.Time
	fails bool
}

// temporalState is the part of Temporal's HTTP API the temporal adapter
// uses: start a workflow, signal it, query it. Without the temporal
// section workflows never finish on their own; a query answers with their
// recorded state.
type temporalState struct {
	mu    sync.Mutex
	wf    map[string]*workflow
	order []string
	// runs finishes workflows after a drawn time (nil: they run until a
	// complete or cancel signal).
	runs *runs
}

func newTemporal(w *Workflows, seed uint64) *temporalState {
	return &temporalState{wf: map[string]*workflow{}, runs: newRuns(w, seed)}
}

func (t *temporalState) start(id, typ string) (*workflow, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if t.runs != nil {
		t.runs.settle(now)
	}
	if w := t.wf[id]; w != nil && w.Status == "RUNNING" {
		if t.runs != nil {
			t.runs.stats.RejectedDuplicate++
		}
		return w, false
	}
	w := &workflow{ID: id, RunID: nextID("run"), Type: typ, Status: "RUNNING", Started: now.UTC()}
	if t.runs != nil {
		t.runs.begin(w, now)
	}
	if _, seen := t.wf[id]; !seen {
		t.order = append(t.order, id)
	}
	t.wf[id] = w
	if len(t.order) > maxWorkflows {
		delete(t.wf, t.order[0])
		t.order = t.order[1:]
	}
	return w, true
}

func (t *temporalState) signal(id, name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runs != nil {
		t.runs.settle(time.Now())
	}
	w := t.wf[id]
	if w == nil {
		return false
	}
	if t.runs != nil && w.Status != "RUNNING" {
		// A finished workflow takes no signals.
		return false
	}
	w.Signals++
	w.LastSignal = name
	if name == "complete" || name == "cancel" {
		w.Status = "COMPLETED"
		if t.runs != nil {
			t.runs.stats.Completed++
		}
	}
	return true
}

// snapshot is the runs' counts, with the temporal section.
func (t *temporalState) snapshot() *WorkflowStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.runs.settle(time.Now())
	return t.runs.snapshot()
}

func (t *temporalState) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runs != nil {
		t.runs.stats = WorkflowStats{}
	}
}

func (t *temporalState) get(id string) (workflow, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runs != nil {
		t.runs.settle(time.Now())
	}
	w := t.wf[id]
	if w == nil {
		return workflow{}, false
	}
	return *w, true
}

func (s *Server) temporalRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/namespaces/{ns}/workflows/{id}", s.handleStart)
	mux.HandleFunc("POST /api/v1/namespaces/{ns}/workflows/{id}/signal/{name}", s.handleSignal)
	mux.HandleFunc("POST /api/v1/namespaces/{ns}/workflows/{id}/query/{name}", s.handleQuery)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

// temporalCall runs ep's service time and, unless it is a scripted error,
// answers with fn's status and body.
func (s *Server) temporalCall(w http.ResponseWriter, r *http.Request, entry time.Time, ep string, fn func(raw []byte) (int, any)) {
	raw, _ := readBody(r)
	start := time.Now()
	o, err := s.work(r.Context(), ep)
	if rejected(err) {
		writeJSON(w, s.beh.overflowStatus(ep), map[string]any{"message": "over capacity"})
		s.stats.Observe(ep, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(entry), Rejected: true, Kind: "rejected", In: len(raw)})
		return
	}
	if err != nil {
		s.cancelled(ep, entry, start, o.queued, len(raw))
		return
	}
	var status int
	var body any
	kind := ""
	if o.fail != nil {
		status, body, kind = o.fail.status, map[string]any{"message": "scripted failure"}, o.fail.key
		if o.fail.retryAfter != "" {
			w.Header().Set("Retry-After", o.fail.retryAfter)
		}
	} else if status, body = fn(raw); status >= 400 {
		kind = statusKey(status)
	}
	out, _ := json.Marshal(body)
	service := time.Since(start) - o.queued
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(out)
	s.stats.Observe(ep, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Failed: status >= 400, Kind: kind, Stall: o.stall, In: len(raw), Out: len(out)})
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	s.temporalCall(w, r, entry, EPTemporalStart, func(raw []byte) (int, any) {
		var req struct {
			WorkflowType struct {
				Name string `json:"name"`
			} `json:"workflowType"`
			TaskQueue struct {
				Name string `json:"name"`
			} `json:"taskQueue"`
		}
		if json.Unmarshal(raw, &req) != nil || req.WorkflowType.Name == "" || req.TaskQueue.Name == "" {
			return http.StatusBadRequest, map[string]any{"message": "workflowType.name and taskQueue.name are required"}
		}
		wf, ok := s.temporal.start(r.PathValue("id"), req.WorkflowType.Name)
		if !ok {
			return http.StatusConflict, map[string]any{"message": "Workflow execution is already running. WorkflowId: " + wf.ID + ", RunId: " + wf.RunID + "."}
		}
		return http.StatusOK, map[string]any{"runId": wf.RunID, "started": true}
	})
}

func (s *Server) handleSignal(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	s.temporalCall(w, r, entry, EPTemporalSignal, func([]byte) (int, any) {
		if !s.temporal.signal(r.PathValue("id"), r.PathValue("name")) {
			return http.StatusNotFound, map[string]any{"message": "workflow not found for ID: " + r.PathValue("id")}
		}
		return http.StatusOK, map[string]any{}
	})
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	s.temporalCall(w, r, entry, EPTemporalQuery, func([]byte) (int, any) {
		wf, ok := s.temporal.get(r.PathValue("id"))
		if !ok {
			return http.StatusNotFound, map[string]any{"message": "workflow not found for ID: " + r.PathValue("id")}
		}
		state, _ := json.Marshal(map[string]any{
			"status":     wf.Status,
			"signals":    wf.Signals,
			"lastSignal": wf.LastSignal,
			"type":       wf.Type,
			"query":      strings.ToLower(r.PathValue("name")),
		})
		return http.StatusOK, map[string]any{"queryResult": map[string]any{"payloads": []map[string]any{{
			"metadata": map[string]string{"encoding": base64.StdEncoding.EncodeToString([]byte("json/plain"))},
			"data":     base64.StdEncoding.EncodeToString(state),
		}}}}
	})
}
