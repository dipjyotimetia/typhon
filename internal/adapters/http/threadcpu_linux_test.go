package httpadapter

import (
	nethttp "net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
)

func processCPU(t *testing.T) time.Duration {
	t.Helper()
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatal(err)
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// What handshakes are said to cost is CPU time: with many more of them at once
// than there are CPUs, the time each waits for one is left out, so that the
// sum stays within what the process used (which has the server's side too).
func TestHandshakeCPUIsMeasured(t *testing.T) {
	const n = 300
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
	var sum atomic.Int64
	counts := &connCounts{}
	a := New(WithConnCounter(counts.counter()), WithConnNanos(func(name string, d time.Duration) {
		if name == connobs.HandshakeCPU {
			sum.Add(int64(d))
		}
	}))
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": ca, "http2": "false", "max_pending_dials": "0", "connection_mode": "per_user"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(t.Context()) })
	before := processCPU(t)
	burst(t, a, srv.URL, n)
	used, got := processCPU(t)-before, time.Duration(sum.Load())
	t.Logf("%d handshakes: %s of CPU, the process used %s", counts.get(connobs.Handshakes), got, used)
	if got <= n*50*time.Microsecond || got > used*3/4 {
		t.Errorf("handshakes took %s of the process's %s of CPU, which has the server's side too", got, used)
	}
}
