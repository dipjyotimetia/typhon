package mockserver

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Contention stretches the service time by the share of workers busy:
// with fixed 10ms, 4 workers, factor 1 and exponent 1, a request alone
// takes 12.5ms and one with the other three workers busy 20ms.
func TestContentionStretchesWithUtilisation(t *testing.T) {
	cap := &Capacity{Workers: 4, Queue: 4, Contention: &Contention{Factor: 1, Exponent: 1}}
	s := start(t, Config{Endpoints: map[string]Endpoint{EPGRPCEcho: {Latency: fixedMS(10), Capacity: cap}}})
	ctx := context.Background()
	if _, err := s.work(ctx, EPGRPCEcho); err != nil {
		t.Fatal(err)
	}
	// The snapshot lists endpoints that answered a request.
	s.stats.Record(EPGRPCEcho, time.Millisecond, false, 0, 0)
	snap := s.Snapshot().Endpoints[EPGRPCEcho]
	if snap.Contention == nil || snap.Contention.Count != 1 || snap.Contention.TotalMS != 2.5 || snap.Utilisation.Mean != 0.25 {
		t.Fatalf("alone: %+v %+v", snap.Contention, snap.Utilisation)
	}
	lim := s.beh.limits[EPGRPCEcho]
	for range 3 {
		if _, err := lim.Acquire(ctx); err != nil {
			t.Fatal(err)
		}
	}
	begin := time.Now()
	if _, err := s.work(ctx, EPGRPCEcho); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(begin); el < 20*time.Millisecond {
		t.Fatalf("with every worker busy the request took %v, want 20ms", el)
	}
	for range 3 {
		lim.Release()
	}
	snap = s.Snapshot().Endpoints[EPGRPCEcho]
	if snap.Contention.TotalMS != 12.5 || snap.Utilisation.Max != 1 || snap.Utilisation.Mean != 0.625 {
		t.Fatalf("busy: %+v %+v", snap.Contention, snap.Utilisation)
	}
}

func TestContentionValidate(t *testing.T) {
	for _, k := range []Contention{{Factor: -1, Exponent: 1}, {Factor: 1, Exponent: 0.5}} {
		c := Config{Endpoints: map[string]Endpoint{EPCart: {Latency: fixedMS(1), Capacity: &Capacity{Workers: 1, Contention: &k}}}}
		if err := c.Validate(); err == nil {
			t.Fatalf("%+v accepted", k)
		}
	}
}

// A huge factor is refused, and a stretch past what a Duration holds
// saturates: it must not wrap round to no service time at all.
func TestContentionDoesNotOverflow(t *testing.T) {
	c := Config{Endpoints: map[string]Endpoint{EPCart: {Latency: fixedMS(10), Capacity: &Capacity{Workers: 1, Contention: &Contention{Factor: 1e15, Exponent: 1}}}}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "contention.factor") {
		t.Errorf("factor 1e15: %v", err)
	}
	// The largest factor allowed on a service time of two years.
	long := Latency{Kind: "fixed", Fixed: Duration(2 * 365 * 24 * time.Hour)}
	s := start(t, Config{Endpoints: map[string]Endpoint{EPGRPCEcho: {Latency: long, Capacity: &Capacity{Workers: 1, Contention: &Contention{Factor: 1000, Exponent: 1}}}}})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.work(ctx, EPGRPCEcho); err == nil {
		t.Error("a two-year service time stretched 1001 times took none")
	}
}

// The warm-up's factor scales the same way.
func TestWarmupDoesNotOverflow(t *testing.T) {
	tl := &timeline{warmup: &Warmup{Factor: 1e15, Duration: Duration(time.Minute)}}
	if d := tl.warm(10*time.Second, 0); d < 10*time.Second {
		t.Errorf("warmed service time %v", d)
	}
}
