package refserver

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTruthRingWrapKeepsOrderAndSeq(t *testing.T) {
	tl, err := newTruthLog("", 4)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 11 {
		tl.append(TruthRecord{ServiceTimeNS: int64(i)})
	}
	got := tl.query(0)
	if len(got) != 4 {
		t.Fatalf("%d records, want 4", len(got))
	}
	for i, r := range got {
		if want := int64(7 + i); r.ServiceTimeNS != want || r.Seq != uint64(want+1) {
			t.Fatalf("record %d = %+v, want service %d seq %d", i, r, want, want+1)
		}
	}
	if last := tl.query(1); len(last) != 1 || last[0].Seq != 11 {
		t.Fatalf("newest = %+v", last)
	}
}

func TestTruthFileFlushedOnQuery(t *testing.T) {
	path := t.TempDir() + "/truth.jsonl"
	tl, err := newTruthLog(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		tl.append(TruthRecord{Transport: "http"})
	}
	tl.query(1)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(raw), "\n"); n != 3 {
		t.Fatalf("file has %d lines before close, want 3", n)
	}
	tl.append(TruthRecord{Transport: "grpc"})
	if err := tl.close(); err != nil {
		t.Fatal(err)
	}
	if err := tl.close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	raw, _ = os.ReadFile(path)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var last TruthRecord
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil || last.Seq != 4 {
		t.Fatalf("last line %q: %v", lines[len(lines)-1], err)
	}
}

func TestFixedZeroMeansNoSleep(t *testing.T) {
	s := newScriptState(1)
	if err := s.apply(json.RawMessage(`{"latency":{"kind":"fixed","fixed_ns":0}}`)); err != nil {
		t.Fatal(err)
	}
	if d := s.sampleServiceTime(); d != 0 {
		t.Fatalf("explicit fixed_ns 0 sleeps %v", d)
	}
	if err := s.apply(json.RawMessage(`{"latency":{"kind":"fixed"}}`)); err != nil {
		t.Fatal(err)
	}
	if d := s.sampleServiceTime(); d != time.Millisecond {
		t.Fatalf("absent fixed_ns sleeps %v, want the 1ms default", d)
	}
}

func TestCapacityScriptValidation(t *testing.T) {
	for _, raw := range []string{
		`{"concurrency":-1}`,
		`{"queue_limit":3}`,
		`{"concurrency":1,"overflow_status":200}`,
	} {
		if err := newScriptState(1).apply(json.RawMessage(raw)); err == nil {
			t.Errorf("%s: accepted", raw)
		}
	}
}

// TestCapacityQueuesThenRejects holds one worker with a slow request, so a
// second waits in the queue of one and a third is rejected at once.
func TestCapacityQueuesThenRejects(t *testing.T) {
	s, ts := newTestServer(t, `{"latency":{"kind":"fixed","fixed_ns":150000000},"concurrency":1,"queue_limit":1,"overflow_status":429}`)
	got := make([]int, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			resp, err := ts.Client().Get(ts.URL + "/http/echo")
			if err != nil {
				t.Error(err)
				return
			}
			_ = resp.Body.Close()
			got[i] = resp.StatusCode
		})
		time.Sleep(30 * time.Millisecond) // first holds the worker, second queues
	}
	resp, err := ts.Client().Get(ts.URL + "/http/echo")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 429 {
		t.Fatalf("third request = %d, want 429", resp.StatusCode)
	}
	wg.Wait()
	if got[0] != 200 || got[1] != 200 {
		t.Fatalf("first two = %v, want 200s", got)
	}
	var rejected, queued int
	for _, r := range s.truth.query(0) {
		if r.SojournNS < r.ServiceTimeNS+r.QueueNS {
			t.Errorf("sojourn below service+queue: %+v", r)
		}
		if r.Rejected {
			rejected++
			continue
		}
		if r.ServiceTimeNS < 150_000_000 || r.ServiceTimeNS > 400_000_000 {
			t.Errorf("service time includes queueing: %+v", r)
		}
		if r.QueueNS > 50_000_000 {
			queued++
		}
	}
	if rejected != 1 || queued != 1 {
		t.Fatalf("rejected %d queued %d, want 1 and 1: %+v", rejected, queued, s.truth.query(0))
	}
}

func TestCapacityGRPCRejects(t *testing.T) {
	s, _ := newTestServer(t, `{"latency":{"kind":"fixed","fixed_ns":100000000},"concurrency":1}`)
	e := &echoGRPC{srv: s}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = e.Echo(t.Context(), &refserverv1.EchoRequest{})
	}()
	time.Sleep(20 * time.Millisecond)
	if _, err := e.Echo(t.Context(), &refserverv1.EchoRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code = %v, want RESOURCE_EXHAUSTED", status.Code(err))
	}
	<-done
	if recs := s.truth.query(0); len(recs) != 2 || !recs[0].Rejected {
		t.Fatalf("truth %+v", recs)
	}
}

func TestCapacityOffByDefault(t *testing.T) {
	_, ts := newTestServer(t, `{"latency":{"kind":"fixed","fixed_ns":50000000}}`)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			resp, err := ts.Client().Get(ts.URL + "/http/echo")
			if err != nil {
				t.Error(err)
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status %d", resp.StatusCode)
			}
		})
	}
	wg.Wait()
}

// A request whose client goes away while it queues, or while it is
// served, leaves a cancelled truth record, so the server's count agrees
// with the client's; it carries no service time.
func TestCancelledRequestsAreRecorded(t *testing.T) {
	s, _ := newTestServer(t, `{"latency":{"kind":"fixed","fixed_ns":200000000},"concurrency":1,"queue_limit":1}`)
	e := &echoGRPC{srv: s}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = e.Echo(ctx, &refserverv1.EchoRequest{}) // served, cut at 50 ms
	}()
	time.Sleep(10 * time.Millisecond)
	if _, err := e.Echo(ctx, &refserverv1.EchoRequest{}); status.Code(err) == codes.OK {
		t.Fatal("queued request answered after its client went away")
	}
	<-done
	recs := s.truth.query(0)
	if len(recs) != 2 {
		t.Fatalf("truth %+v, want 2 records", recs)
	}
	for _, r := range recs {
		if !r.Cancelled || r.ServiceTimeNS != 0 || r.GRPCCode != codes.Canceled.String() {
			t.Fatalf("record %+v, want cancelled with no service time", r)
		}
	}
}
