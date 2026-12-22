package mockserver

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// A session the client closed counts as "client" even when a server close
// comes up while the client's is being answered: a ping whose connection
// closed under it was recorded as a ping timeout (one failure of
// TestWSPushAndAcks in CI).
func TestWSClientCloseIsNotTheServers(t *testing.T) {
	for name, after := range map[string]func(*wsSession, context.Context){
		"ping": func(ss *wsSession, ctx context.Context) { ss.pinger(ctx) },
		"idle": func(ss *wsSession, _ context.Context) {
			ss.closeWith(websocket.StatusGoingAway, "idle timeout", "1001")
		},
		"expiry": func(ss *wsSession, _ context.Context) {
			ss.closeWith(websocket.StatusServiceRestart, "service restart", "1012")
		},
	} {
		// The idle and ping closes use 1001 too.
		code := websocket.StatusGoingAway
		if name == "expiry" {
			code = websocket.StatusNormalClosure
		}
		t.Run(name, func(t *testing.T) {
			got := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := websocket.Accept(w, r, nil)
				if err != nil {
					got <- err.Error()
					return
				}
				defer c.CloseNow()
				ss := &wsSession{c: c, cfg: &WSConn{PingInterval: Duration(time.Millisecond)}}
				_, _, err = c.Read(r.Context()) // the client's close, answered
				after(ss, r.Context())
				got <- ending(ss.closedBy.Load(), err)
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, _, err := websocket.Dial(ctx, srv.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			_ = c.Close(code, "")
			if g := <-got; g != "client" {
				t.Errorf("a session the client closed counts as %q", g)
			}
		})
	}
}

func TestWSEnding(t *testing.T) {
	frame := func(code websocket.StatusCode) error {
		return fmt.Errorf("received close frame: %w", websocket.CloseError{Code: code})
	}
	lost := errors.New("connection reset by peer")
	// The server's 1012, sent first unless the client's close was in.
	expired := func(received websocket.StatusCode, sentFirst bool) *wsClose {
		return &wsClose{key: "1012", received: received, sentFirst: sentFirst}
	}
	for _, tc := range []struct {
		name string
		by   *wsClose
		err  error
		want string
	}{
		{"the client closed", nil, frame(1000), "client"},
		{"the connection was lost", nil, lost, "dropped"},
		{"the client echoed the server's close", expired(-1, true), frame(1012), "1012"},
		{"it answered without a code", expired(-1, true), frame(1005), "1012"},
		{"it never answered", expired(-1, false), lost, "1012"},
		{"the closing handshake read the echo", expired(1012, true), nil, "1012"},
		{"the client's close came first", expired(-1, false), frame(1000), "client"},
		{"the closing handshake read the client's own close", expired(1000, false), nil, "client"},
		{"the client answered with a code of its own", expired(-1, true), frame(1000), "1012"},
		{"the closing handshake read such an answer", expired(1000, true), nil, "1012"},
		{"the client's close came first with the same code", expired(-1, false), frame(1012), "client"},
		{"a scripted reset", &wsClose{key: "reset", received: -1}, nil, "reset"},
	} {
		if got := ending(tc.by, tc.err); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// rawChat is a WebSocket client of the mock's chat that answers a close as
// it likes. The library's own client only ever echoes the code.
func rawChat(t *testing.T, s *Server) (net.Conn, *bufio.Reader) {
	t.Helper()
	c, err := net.Dial("tcp", s.HTTPAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintf(c, "GET /ws/chat HTTP/1.1\r\nHost: mock\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
	r := bufio.NewReader(c)
	res, err := http.ReadResponse(r, nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusSwitchingProtocols {
		t.Fatal(res.Status)
	}
	return c, r
}

// maskedFrame is a client's frame (masked with zeros).
func maskedFrame(opcode byte, payload string) []byte {
	return append([]byte{0x80 | opcode, 0x80 | byte(len(payload)), 0, 0, 0, 0}, payload...)
}

func closePayload(code int) string {
	return string(binary.BigEndian.AppendUint16(nil, uint16(code)))
}

// soleClose is the one session's closesByCode key, once it ended.
func soleClose(t *testing.T, s *Server) string {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		for k := range s.Snapshot().WS.ClosesByCode {
			return k
		}
	}
	t.Fatal("the session never ended")
	return ""
}

// A server close that the peer answers with a code of its own (some
// libraries always answer 1000) is still the server's.
func TestWSServerCloseAnsweredWithAnotherCode(t *testing.T) {
	for _, code := range []int{1000, 1001, 1012} {
		s := start(t, Config{WS: &WSConn{MaxSession: &Latency{Kind: "fixed", Fixed: Duration(20 * time.Millisecond)}}})
		c, r := rawChat(t, s)
		head := make([]byte, 2)
		if _, err := io.ReadFull(r, head); err != nil || head[0] != 0x88 {
			t.Fatalf("no close frame: % x %v", head, err)
		}
		if _, err := c.Write(maskedFrame(8, closePayload(code))); err != nil {
			t.Fatal(err)
		}
		if got := soleClose(t, s); got != "1012" {
			t.Errorf("a 1012 answered with %d counts as %q", code, got)
		}
	}
}

// A client's close the server already holds, behind a message it is still
// serving, came before the close the server sends then.
func TestWSClientCloseWaitingBehindAMessage(t *testing.T) {
	s := start(t, Config{
		WS:        &WSConn{MaxSession: &Latency{Kind: "fixed", Fixed: Duration(100 * time.Millisecond)}},
		Endpoints: map[string]Endpoint{EPWSMessage: {Latency: fixedMS(300)}},
	})
	c, _ := rawChat(t, s)
	if _, err := c.Write(append(maskedFrame(1, "hi"), maskedFrame(8, closePayload(1000))...)); err != nil {
		t.Fatal(err)
	}
	if got := soleClose(t, s); got != "client" {
		t.Errorf("the client's close counts as %q", got)
	}
}
