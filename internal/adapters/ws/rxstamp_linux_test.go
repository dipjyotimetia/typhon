//go:build linux

package ws

import (
	"context"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

// Regression (round 2, finding 4): a reply is dated by the kernel's
// receive time, so a reader that gets to it late does not add its delay.
func TestRxConnDatesReadsByKernelArrival(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				// Reply once the client has its stamps on.
				if _, err := c.Read(make([]byte, 1)); err != nil {
					return
				}
				_, _ = c.Write([]byte("reply"))
			}()
		}
	}()
	// The kernel turns receive stamps on for the host a little after the
	// first socket asks (a deferred switch), so a first try may read
	// without one; that read is dated when it returned.
	var lag time.Duration
	for range 20 {
		raw, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		c := stampConn(raw)
		rx, ok := c.(*rxConn)
		if !ok {
			c.Close()
			t.Skip("kernel refused SO_TIMESTAMPNS")
		}
		if _, err := c.Write([]byte("g")); err != nil {
			t.Fatal(err)
		}
		// The reply arrives at once; the reader gets to it 80 ms later.
		time.Sleep(80 * time.Millisecond)
		buf := make([]byte, 16)
		n, err := rx.Read(buf)
		if err != nil || string(buf[:n]) != "reply" {
			t.Fatalf("read %q %v", buf[:n], err)
		}
		now := adaptersdk.MonoNano()
		lag = time.Duration(now - rx.arrivedAt(adaptersdk.MonoNano))
		// End of stream is io.EOF, and WriteTo goes through Read.
		if _, err := io.Copy(io.Discard, rx); err != nil {
			t.Fatalf("copy to EOF: %v", err)
		}
		c.Close()
		if lag > 0 {
			break
		}
	}
	if lag < 70*time.Millisecond || lag > 2*time.Second {
		t.Fatalf("arrival %v before the read, want about 80ms", lag)
	}
}

// A session's connection carries the receive times, so ws_receive's rtt
// and completion are the reply's arrival.
func TestSessionUsesKernelStamps(t *testing.T) {
	srv := &sessionServer{}
	hs := httptest.NewServer(srv.handler())
	defer hs.Close()
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)
	mustOK(t, wsExec(t, a, ctx, "vu", KindConnect, map[string]any{"url": "ws" + strings.TrimPrefix(hs.URL, "http")}))
	if s := a.session("vu", ""); s == nil || s.rx == nil {
		t.Fatal("session has no receive-time source")
	}
	mustOK(t, wsExec(t, a, ctx, "vu", KindSend, map[string]any{"message": "hi"}))
	time.Sleep(50 * time.Millisecond)
	out := wsExec(t, a, ctx, "vu", KindReceive, map[string]any{})
	mustOK(t, out)
	// The echo was queued long before the op: it completes at dispatch,
	// and its rtt is the echo's, not the 50 ms the op started later.
	if rtt := time.Duration(out.GetPhasesNano()["rtt"]); rtt <= 0 || rtt > 40*time.Millisecond {
		t.Fatalf("rtt %v", rtt)
	}
	if out.GetCompleteTimeUnixNano() != out.GetDispatchTimeUnixNano() {
		t.Fatalf("complete %d dispatch %d", out.GetCompleteTimeUnixNano(), out.GetDispatchTimeUnixNano())
	}
}
