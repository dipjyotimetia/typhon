package refserver

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/internal/admission"
)

// LatencyKind selects the service-time distribution.
type LatencyKind string

const (
	LatencyFixed       LatencyKind = "fixed"
	LatencyBimodal     LatencyKind = "bimodal"
	LatencyHeavyTailed LatencyKind = "heavy_tailed"
)

// LatencyScript configures synthetic service time per request.
type LatencyScript struct {
	Kind LatencyKind `json:"kind"`

	// FixedNS is the fixed kind's service time. Left out it is 1 ms; an
	// explicit 0 means no sleep at all (a zero-latency baseline).
	FixedNS int64 `json:"fixed_ns,omitempty"`

	// Bimodal: two modes with given weights (0–1, should sum to ~1).
	LowNS      int64   `json:"low_ns,omitempty"`
	HighNS     int64   `json:"high_ns,omitempty"`
	HighWeight float64 `json:"high_weight,omitempty"`

	// Heavy-tailed: lognormal-ish via exp of normal.
	MedianNS float64 `json:"median_ns,omitempty"`
	Sigma    float64 `json:"sigma,omitempty"`
}

// SlowBodyScript trickles the response body.
type SlowBodyScript struct {
	Enabled     bool  `json:"enabled"`
	BytesPerSec int64 `json:"bytes_per_sec"`
	BodyBytes   int   `json:"body_bytes"`
}

// Script is the active behaviour profile for refserver.
type Script struct {
	Latency   LatencyScript  `json:"latency"`
	ErrorRate float64        `json:"error_rate"`
	SlowBody  SlowBodyScript `json:"slow_body"`
	RandSeed  int64          `json:"rand_seed"`
	ResetConn bool           `json:"reset_connection"`

	// Concurrency, when positive, is how many requests are served at once
	// (the server's workers). Off (0) by default: every request is served
	// at once.
	Concurrency int `json:"concurrency,omitempty"`
	// QueueLimit is how many requests may wait for a worker when all are
	// busy; past it a request is rejected at once with OverflowStatus.
	// Needs Concurrency.
	QueueLimit int `json:"queue_limit,omitempty"`
	// OverflowStatus is the HTTP status of a rejected request (default
	// 503). gRPC answers RESOURCE_EXHAUSTED.
	OverflowStatus int `json:"overflow_status,omitempty"`

	// StallUntilMono pauses all handlers until this monotonic instant (0 = off).
	StallUntilMono int64 `json:"stall_until_mono_ns,omitempty"`
	// StallFor parses as duration string on ingest (see ApplyScriptJSON).
	stallFor time.Duration
}

type scriptState struct {
	mu     sync.RWMutex
	script Script

	// rngMu serialises use of rng, which is not safe for concurrent use.
	rngMu sync.Mutex
	rng   *rand.Rand

	// limiter is the capacity model of the current script (nil when
	// Concurrency is 0). A request keeps the limiter it acquired from, so a
	// new script never releases a slot it did not hand out.
	limiter *admission.Limiter
}

func newScriptState(seed int64) *scriptState {
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	return &scriptState{
		script: Script{
			Latency:  LatencyScript{Kind: LatencyFixed, FixedNS: 1_000_000},
			RandSeed: seed,
		},
		rng: rand.New(rand.NewSource(seed)),
	}
}

func (s *scriptState) apply(raw json.RawMessage) error {
	var envelope struct {
		Script
		StallFor string `json:"stall_for"`
	}
	// probe tells a fixed_ns left out (default 1 ms) from an explicit 0.
	var probe struct {
		Latency struct {
			FixedNS *int64 `json:"fixed_ns"`
		} `json:"latency"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &envelope); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &probe); err != nil {
			return err
		}
	}
	cfg := envelope.Script
	if cfg.Concurrency < 0 || cfg.QueueLimit < 0 {
		return errors.New("concurrency and queue_limit must not be negative")
	}
	if cfg.QueueLimit > 0 && cfg.Concurrency == 0 {
		return errors.New("queue_limit needs concurrency")
	}
	if cfg.OverflowStatus != 0 && (cfg.OverflowStatus < 400 || cfg.OverflowStatus > 599) {
		return errors.New("overflow_status must be 4xx or 5xx")
	}
	if envelope.StallFor != "" {
		d, err := time.ParseDuration(envelope.StallFor)
		if err != nil {
			return err
		}
		cfg.stallFor = d
		cfg.StallUntilMono = time.Now().UnixNano() + d.Nanoseconds()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg.RandSeed == 0 {
		cfg.RandSeed = s.script.RandSeed
	}
	if cfg.Latency.Kind == "" {
		cfg.Latency.Kind = LatencyFixed
	}
	if cfg.Latency.Kind == LatencyFixed && probe.Latency.FixedNS == nil {
		cfg.Latency.FixedNS = 1_000_000
	}
	s.limiter = admission.New(cfg.Concurrency, cfg.QueueLimit, 0)
	s.rngMu.Lock()
	s.rng = rand.New(rand.NewSource(cfg.RandSeed))
	s.rngMu.Unlock()
	s.script = cfg
	return nil
}

// float64 draws from the script's seeded source.
func (s *scriptState) float64() float64 {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	return s.rng.Float64()
}

// normFloat64 draws a standard normal value from the script's seeded source.
func (s *scriptState) normFloat64() float64 {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	return s.rng.NormFloat64()
}

// admission returns the current capacity model (nil when off) and the
// status a rejected HTTP request gets.
func (s *scriptState) admission() (*admission.Limiter, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.script.OverflowStatus
	if st == 0 {
		st = 503
	}
	return s.limiter, st
}

func (s *scriptState) snapshot() Script {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.script
}

func (s *scriptState) sampleServiceTime() time.Duration {
	s.mu.RLock()
	sc := s.script
	s.mu.RUnlock()

	var ns float64
	switch sc.Latency.Kind {
	case LatencyBimodal:
		low, high := float64(sc.Latency.LowNS), float64(sc.Latency.HighNS)
		if sc.Latency.HighWeight > 0 && s.float64() < sc.Latency.HighWeight {
			ns = high
		} else {
			ns = low
		}
	case LatencyHeavyTailed:
		median := sc.Latency.MedianNS
		if median <= 0 {
			median = 5_000_000
		}
		sigma := sc.Latency.Sigma
		if sigma <= 0 {
			sigma = 0.8
		}
		ns = median * math.Exp(s.normFloat64()*sigma)
	case LatencyFixed, "":
		ns = float64(sc.Latency.FixedNS)
	default:
		ns = float64(sc.Latency.FixedNS)
	}
	if ns < 0 {
		ns = 0
	}
	return time.Duration(ns)
}

func (s *scriptState) shouldError() bool {
	s.mu.RLock()
	rate := s.script.ErrorRate
	s.mu.RUnlock()
	if rate <= 0 {
		return false
	}
	return s.float64() < rate
}

func (s *scriptState) shouldReset() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.script.ResetConn
}

// waitStall blocks while a scripted stall is active, or until ctx is done.
func (s *scriptState) waitStall(ctx context.Context) {
	for {
		s.mu.RLock()
		until := s.script.StallUntilMono
		s.mu.RUnlock()
		if until == 0 {
			return
		}
		now := time.Now().UnixNano()
		if now >= until {
			s.mu.Lock()
			if s.script.StallUntilMono == until {
				s.script.StallUntilMono = 0
			}
			s.mu.Unlock()
			return
		}
		t := time.NewTimer(time.Duration(until-now) / 10)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

func (s *scriptState) slowBody() SlowBodyScript {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.script.SlowBody
}
