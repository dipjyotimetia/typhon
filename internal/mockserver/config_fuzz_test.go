package mockserver

import (
	"os"
	"path/filepath"
	"testing"
)

// FuzzLoadConfig loads arbitrary mock configs. A config that validates
// must never draw a negative service time.
func FuzzLoadConfig(f *testing.F) {
	if b, err := os.ReadFile("../../deploy/demo/mock-config.yaml"); err == nil {
		f.Add(string(b))
	}
	f.Add("endpoints:\n  http.login: {latency: {kind: uniform, min: 1ms, max: 5ms}, errorRate: 0.5, errorStatus: 429}\n")
	f.Add("seed: 7\nqueueLimit: 10\nendpoints:\n  grpc.echo: {latency: {kind: lognormal, median: 1ms, p99: 10ms, max: 20ms}}\n")
	f.Add("pauses: {every: 2s, jitter: 1s, duration: {kind: lognormal, median: 40ms, p99: 250ms}}\nwarmup: {duration: 30s, factor: 3}\npayload: {descriptionMedian: 180, descriptionP99: 2500}\n")
	f.Add("http: {idleTimeout: 5s, maxRequestsPerConn: 100, maxConns: 2000}\ngrpc: {maxConcurrentStreams: 100, maxConnectionAge: 30s}\nws: {pingInterval: 10s, idleTimeout: 60s, maxSession: {kind: fixed, fixed: 1m}, push: {every: {kind: uniform, min: 2s, max: 8s}, size: 200}, maxConns: 10}\n")
	f.Add("endpoints:\n  http.checkout:\n    errors:\n      - {rate: 0.5, kind: status, status: 429, retryAfter: 1s}\n      - {rate: 0.1, kind: hang, for: 1s}\n    burst: {every: 90s, jitter: 20s, duration: 4s, factor: 30}\n  grpc.echo: {errors: [{rate: 0.1, kind: status, code: INTERNAL}]}\n  ws.message: {errors: [{rate: 0.1, kind: close, code: 1013}]}\n")
	f.Add("listen: {https: 127.0.0.1:0}\ntls: {hosts: [localhost], http2: false, maxConcurrentStreams: 50, grpc: true}\n")
	f.Add("listen: {https: 127.0.0.1:0, grpc: 127.0.0.1:0}\ntls: {hosts: [localhost], maxConcurrentStreams: 50, grpc: true}\n")
	f.Add("endpoints:\n  http.cart: {capacity: {workers: 4, contention: {factor: 1, exponent: 2}}}\n")
	f.Add("auth: {tokenTTL: 45s, refreshTTL: 30m}\n")
	f.Add("grpc: {feed: {frames: {kind: lognormal, median: 20, p99: 200}, size: {kind: uniform, min: 10, max: 900}, every: {kind: fixed, fixed: 5ms}}}\n")
	f.Add("http: {gzip: {minBytes: 1024, level: 9}}\n")
	f.Add("pubsub: {ackDeadline: 10s, duplicateRate: 0.002, maxDeliveryAttempts: 5}\n")
	f.Add("temporal: {runTime: {kind: lognormal, median: 2s, p99: 20s}, failRate: 0.01}\n")
	f.Fuzz(func(t *testing.T, body string) {
		path := filepath.Join(t.TempDir(), "mock.yaml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(path)
		if err != nil {
			return
		}
		if p := cfg.Pauses; p != nil {
			for _, n := range []float64{-8, 0, 8} {
				if d := p.Duration.sample(0.5, n); d < 0 {
					t.Fatalf("valid pauses %+v draw %v", p, d)
				}
			}
		}
		if _, err := New(cfg); err != nil {
			t.Fatalf("a config that loads is refused by New: %v", err)
		}
		for name, ep := range cfg.Endpoints {
			for _, u := range []float64{0, 0.5, 0.999999} {
				for _, n := range []float64{-8, 0, 8} {
					if d := ep.Latency.sample(u, n); d < 0 {
						t.Fatalf("endpoint %s: valid latency %+v draws %v", name, ep.Latency, d)
					}
				}
			}
		}
	})
}
