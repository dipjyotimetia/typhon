package mockserver

import (
	"bytes"
	"context"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestPerEndpointStreams checks that an endpoint's draws depend only on the
// seed and its name, not on how requests to other endpoints interleave.
func TestPerEndpointStreams(t *testing.T) {
	l := Latency{Kind: "lognormal", Median: Duration(5 * time.Millisecond), P99: Duration(30 * time.Millisecond)}
	cfg := Config{Seed: 42, Endpoints: map[string]Endpoint{"a": {Latency: l, ErrorRate: 0.3}, "b": {Latency: l, ErrorRate: 0.3}}}
	type draw struct {
		d time.Duration
		f bool
	}
	seq := func(interleave bool) []draw {
		b := newBehaviour(cfg)
		out := make([]draw, 0, 50)
		for i := range 50 {
			if interleave && i%3 == 0 {
				b.draw("b")
				b.draw("b")
			}
			d, f := b.draw("a")
			out = append(out, draw{d, f})
		}
		return out
	}
	alone, mixed := seq(false), seq(true)
	for i := range alone {
		if alone[i] != mixed[i] {
			t.Fatalf("draw %d of a changed when b was used: %v vs %v", i, alone[i], mixed[i])
		}
	}
	// Two endpoints with the same distribution still get different streams.
	b := newBehaviour(cfg)
	same := 0
	for range 20 {
		da, _ := b.draw("a")
		db, _ := b.draw("b")
		if da == db {
			same++
		}
	}
	if same == 20 {
		t.Fatal("endpoints a and b share one sequence")
	}
	// A different seed gives a different sequence.
	other := newBehaviour(Config{Seed: 43, Endpoints: cfg.Endpoints})
	if d, _ := other.draw("a"); d == alone[0].d {
		t.Fatal("seed 43 repeated seed 42's first draw")
	}
}

func TestMixtureLatency(t *testing.T) {
	ms := time.Millisecond
	l := Latency{Kind: "mixture", Components: []Component{
		{Weight: 95, Latency: Latency{Kind: "lognormal", Median: Duration(20 * ms), P99: Duration(60 * ms)}},
		{Weight: 5, Latency: Latency{Kind: "fixed", Fixed: Duration(800 * ms)}},
	}}
	if err := l.validate(); err != nil {
		t.Fatal(err)
	}
	b := newBehaviour(Config{Seed: 11, Endpoints: map[string]Endpoint{"x": {Latency: l}}})
	const n = 100_000
	draws := make([]float64, n)
	slow := 0
	for i := range draws {
		d, _ := b.draw("x")
		draws[i] = float64(d)
		if d == 800*ms {
			slow++
		}
	}
	if frac := float64(slow) / n; math.Abs(frac-0.05) > 0.005 {
		t.Fatalf("slow mode drew %.4f of requests, want 0.05", frac)
	}
	for _, q := range []float64{0.5, 0.9} {
		got, want := quantile(draws, q), float64(l.Quantile(q))
		if math.Abs(got-want)/want > 0.03 {
			t.Errorf("q%g sampled %v, distribution %v", q, time.Duration(got), time.Duration(want))
		}
	}
	if got := l.Quantile(0.99); got < 790*ms || got > 801*ms {
		t.Errorf("p99 %v, want the slow mode (800ms)", got)
	}
	// Seeded: the same seed repeats the sequence.
	again := newBehaviour(Config{Seed: 11, Endpoints: map[string]Endpoint{"x": {Latency: l}}})
	for i := range 100 {
		if d, _ := again.draw("x"); float64(d) != draws[i] {
			t.Fatalf("draw %d not repeated", i)
		}
	}
}

func TestMixtureAndCapacityValidation(t *testing.T) {
	fixed := Latency{Kind: "fixed", Fixed: Duration(time.Millisecond)}
	bad := []Endpoint{
		{Latency: Latency{Kind: "mixture"}},
		{Latency: Latency{Kind: "mixture", Components: []Component{{Weight: 0, Latency: fixed}}}},
		{Latency: Latency{Kind: "mixture", Components: []Component{{Weight: 1, Latency: Latency{Kind: "mixture", Components: []Component{{Weight: 1, Latency: fixed}}}}}}},
		{Latency: Latency{Kind: "mixture", Components: []Component{{Weight: 1, Latency: Latency{Kind: "uniform", Min: 5, Max: 1}}}}},
		{Latency: Latency{Kind: "fixed", Components: []Component{{Weight: 1, Latency: fixed}}}},
		{Capacity: &Capacity{Workers: 0}},
		{Capacity: &Capacity{Workers: 1, Queue: -1}},
		{Capacity: &Capacity{Workers: 1, OverflowStatus: 302}},
		{Capacity: &Capacity{Workers: 1, QueueTimeout: -1}},
	}
	for i, e := range bad {
		if (Config{Endpoints: map[string]Endpoint{EPProduct: e}}).Validate() == nil {
			t.Errorf("endpoint %d accepted: %+v", i, e)
		}
	}
	path := filepath.Join(t.TempDir(), "m.yaml")
	src := `endpoints:
  http.product:
    latency:
      kind: mixture
      components:
        - {weight: 0.95, latency: {kind: lognormal, median: 20ms, p99: 60ms}}
        - {weight: 0.05, latency: {kind: fixed, fixed: 800ms}}
    capacity: {workers: 8, queue: 32, overflowStatus: 429, queueTimeout: 2s}
`
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	e := c.Endpoints[EPProduct]
	if len(e.Latency.Components) != 2 || e.Capacity == nil || e.Capacity.Workers != 8 || e.Capacity.QueueTimeout != Duration(2*time.Second) {
		t.Fatalf("loaded %+v", e)
	}
	if c.Endpoints[EPLogin].Capacity != nil {
		t.Fatal("capacity is on for an endpoint that did not ask for it")
	}
}

// TestCapacityQueuesAndRejects holds the one worker with a slow request,
// so a second queues and a third is turned away.
func TestCapacityQueuesAndRejects(t *testing.T) {
	s, err := New(Config{Seed: 1, Listen: Listen{HTTP: "127.0.0.1:0"}, Endpoints: map[string]Endpoint{
		EPProduct: {
			Latency:  Latency{Kind: "fixed", Fixed: Duration(150 * time.Millisecond)},
			Capacity: &Capacity{Workers: 1, Queue: 1, OverflowStatus: 429},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	url := "http://" + s.HTTPAddr + "/api/products/7"
	get := func() int {
		res, err := http.Get(url)
		if err != nil {
			t.Error(err)
			return 0
		}
		_ = res.Body.Close()
		return res.StatusCode
	}
	codes := make([]int, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() { codes[i] = get() })
		time.Sleep(30 * time.Millisecond)
	}
	if c := get(); c != 429 {
		t.Fatalf("third request = %d, want 429", c)
	}
	wg.Wait()
	if codes[0] != 200 || codes[1] != 200 {
		t.Fatalf("first two = %v, want 200s", codes)
	}
	e := s.Stats().Snapshot().Endpoints[EPProduct]
	if e.Count != 3 || e.Errors != 1 || e.Rejected != 1 {
		t.Fatalf("count %d errors %d rejected %d, want 3 1 1", e.Count, e.Errors, e.Rejected)
	}
	if e.MaxMS > 250 {
		t.Errorf("service max %.1f ms includes queueing", e.MaxMS)
	}
	// The rejected request was not served: its ~0 service time is not in
	// the service figures, which are the two served requests' 150 ms.
	if e.P50MS < 140 || e.MeanMS < 140 {
		t.Errorf("service p50 %.1f ms, mean %.1f ms: the rejected request pulled them down", e.P50MS, e.MeanMS)
	}
	if e.Queue.MaxMS < 80 || e.Total.MaxMS < e.MaxMS+e.Queue.MaxMS*0.9 {
		t.Errorf("queue max %.1f ms, total max %.1f ms: queueing not reported", e.Queue.MaxMS, e.Total.MaxMS)
	}
	var prom bytes.Buffer
	s.Stats().WritePrometheus(&prom)
	for _, want := range []string{
		`typhon_mock_requests_total{endpoint="http.product",protocol="http",outcome="rejected"} 1`,
		`typhon_mock_requests_total{endpoint="http.product",protocol="http",outcome="error"} 0`,
		`typhon_mock_requests_total{endpoint="http.product",protocol="http",outcome="ok"} 2`,
		`typhon_mock_service_seconds_count{endpoint="http.product",protocol="http"} 2`,
		`typhon_mock_service_seconds_bucket{endpoint="http.product",protocol="http",le="+Inf"} 2`,
	} {
		if !strings.Contains(prom.String(), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
}

func TestCapacityQueueTimeout(t *testing.T) {
	s, err := New(Config{Seed: 1, Listen: Listen{HTTP: "127.0.0.1:0"}, Endpoints: map[string]Endpoint{
		EPProduct: {
			Latency:  Latency{Kind: "fixed", Fixed: Duration(200 * time.Millisecond)},
			Capacity: &Capacity{Workers: 1, Queue: 5, QueueTimeout: Duration(40 * time.Millisecond)},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	url := "http://" + s.HTTPAddr + "/api/products/7"
	done := make(chan struct{})
	go func() {
		defer close(done)
		if res, err := http.Get(url); err == nil {
			_ = res.Body.Close()
		}
	}()
	time.Sleep(30 * time.Millisecond)
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	<-done
	if res.StatusCode != 503 {
		t.Fatalf("timed-out wait = %d, want 503", res.StatusCode)
	}
	if e := s.Stats().Snapshot().Endpoints[EPProduct]; e.Rejected != 1 || e.Queue.MaxMS < 35 {
		t.Fatalf("rejected %d queue max %.1f ms", e.Rejected, e.Queue.MaxMS)
	}
}

func TestStatsBucketsCumulative(t *testing.T) {
	s := newStats()
	for _, d := range []time.Duration{500 * time.Microsecond, 3 * time.Millisecond, 3 * time.Millisecond, time.Hour} {
		s.Record(EPLogin, d, false, 0, 0)
	}
	var buf bytes.Buffer
	s.WritePrometheus(&buf)
	var prev int64 = -1
	for line := range strings.SplitSeq(buf.String(), "\n") {
		if !strings.HasPrefix(line, `typhon_mock_service_seconds_bucket{endpoint="http.login"`) {
			continue
		}
		var n int64
		f := strings.Fields(line)
		for _, c := range f[len(f)-1] {
			n = n*10 + int64(c-'0')
		}
		if n < prev {
			t.Fatalf("bucket counts fall: %s", line)
		}
		prev = n
	}
	if prev != 4 {
		t.Fatalf("+Inf bucket %d, want 4", prev)
	}
	e := s.Snapshot().Endpoints[EPLogin]
	if e.Total.P50MS != e.P50MS || e.Queue.MaxMS != 0 {
		t.Fatalf("Record without queueing: total %+v queue %+v", e.Total, e.Queue)
	}
}

// Every mock config in examples/mocks loads, so the examples stay valid.
func TestExampleMockConfigsLoad(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "examples", "mocks", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no example mock configs: %v", err)
	}
	for _, f := range files {
		if _, err := LoadConfig(f); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

// On an endpoint whose capacity made requests wait or turned them away,
// verify compares the client's latency with the server's total time
// (queue and service, rejected requests included), which is what the
// client timed, not with the service time. Counts are still compared.
func TestVerifyComparesTotalTimeWhenQueued(t *testing.T) {
	maps := []Mapping{{Endpoint: EPProduct, Steps: []string{"get"}}}
	queued := EndpointSnapshot{Count: 10, P50MS: 20, P95MS: 40, P99MS: 50, MeanMS: 22,
		Queue: Timing{P99MS: 30, MaxMS: 35},
		Total: Timing{P50MS: 25, P95MS: 70, P99MS: 80, MeanMS: 30}}
	sum := ClientSummary{Metrics: map[string]clientMetric{"get.latency_nano": {Count: 10, P50MS: 25.5, P95MS: 70.5, P99MS: 80.5, MeanMS: 30.5}}}
	rows := Compare(sum, Snapshot{Endpoints: map[string]EndpointSnapshot{EPProduct: queued}}, maps, DefaultTolerance)
	if len(rows) != 1 || !rows[0].OK() || !rows[0].Total || rows[0].Server[1] != 70 || !strings.Contains(rows[0].Note, "total time") {
		t.Fatalf("queued: rows %+v", rows)
	}
	// Compared on service time, the queueing would read as a 30 ms gap.
	noQueue := queued
	noQueue.Queue = Timing{}
	if rows := Compare(sum, Snapshot{Endpoints: map[string]EndpointSnapshot{EPProduct: noQueue}}, maps, DefaultTolerance); rows[0].OK() || rows[0].Total {
		t.Fatalf("no queueing: compared on total time, rows %+v", rows)
	}
	// Rejected requests are in both the client's latency and the total.
	rejected := EndpointSnapshot{Count: 10, Errors: 2, Rejected: 2, P50MS: 100, P95MS: 100, P99MS: 100, MeanMS: 100,
		Total: Timing{P50MS: 80, P95MS: 100.5, P99MS: 100.5, MeanMS: 80.5}}
	sum.Metrics["get.latency_nano"] = clientMetric{Count: 10, Errors: 2, P50MS: 80, P95MS: 101, P99MS: 101, MeanMS: 81}
	rows = Compare(sum, Snapshot{Endpoints: map[string]EndpointSnapshot{EPProduct: rejected}}, maps, DefaultTolerance)
	if !rows[0].OK() || !strings.Contains(rows[0].Note, "2 rejected") {
		t.Fatalf("rejected: rows %+v", rows)
	}
	sum.Metrics["get.latency_nano"] = clientMetric{Count: 9, Errors: 2}
	if rows := Compare(sum, Snapshot{Endpoints: map[string]EndpointSnapshot{EPProduct: rejected}}, maps, DefaultTolerance); rows[0].OK() {
		t.Fatal("a count mismatch passed")
	}
}

// A request whose client gives up while it waits for a worker is
// recorded as cancelled (an error), so the server's count agrees with
// what the client sent; it is not a service-time sample.
func TestCancelledWhileQueuedIsRecorded(t *testing.T) {
	s, err := New(Config{Seed: 1, Listen: Listen{HTTP: "127.0.0.1:0"}, Endpoints: map[string]Endpoint{
		EPProduct: {
			Latency:  Latency{Kind: "fixed", Fixed: Duration(200 * time.Millisecond)},
			Capacity: &Capacity{Workers: 1, Queue: 1, OverflowStatus: 429},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	url := "http://" + s.HTTPAddr + "/api/products/7"
	var wg sync.WaitGroup
	wg.Go(func() {
		res, err := http.Get(url)
		if err != nil {
			t.Error(err)
			return
		}
		_ = res.Body.Close()
	})
	time.Sleep(30 * time.Millisecond)
	impatient := &http.Client{Timeout: 50 * time.Millisecond}
	if res, err := impatient.Get(url); err == nil {
		_ = res.Body.Close()
		t.Fatal("queued request answered within 50 ms")
	}
	wg.Wait()
	deadline := time.Now().Add(time.Second)
	var e EndpointSnapshot
	for time.Now().Before(deadline) {
		if e = s.Stats().Snapshot().Endpoints[EPProduct]; e.Count == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if e.Count != 2 || e.Errors != 1 || e.Cancelled != 1 || e.Rejected != 0 {
		t.Fatalf("count %d errors %d cancelled %d rejected %d, want 2 1 1 0", e.Count, e.Errors, e.Cancelled, e.Rejected)
	}
	if e.P50MS < 190 {
		t.Errorf("service p50 %.1f ms: the cancelled request is in the service time", e.P50MS)
	}
	var prom bytes.Buffer
	s.Stats().WritePrometheus(&prom)
	for _, want := range []string{
		`typhon_mock_requests_total{endpoint="http.product",protocol="http",outcome="cancelled"} 1`,
		`typhon_mock_requests_total{endpoint="http.product",protocol="http",outcome="error"} 0`,
		`typhon_mock_service_seconds_count{endpoint="http.product",protocol="http"} 1`,
	} {
		if !strings.Contains(prom.String(), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
}
