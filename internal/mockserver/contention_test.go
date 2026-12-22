package mockserver

import (
	"context"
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
