package mockserver

import (
	"context"
	"errors"
	"fmt"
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
		"expiry": func(ss *wsSession, _ context.Context) {
			ss.closeWith(websocket.StatusServiceRestart, "service restart", "1012")
		},
	} {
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
			_ = c.Close(websocket.StatusNormalClosure, "")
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
	expired := func(received websocket.StatusCode) *wsClose {
		return &wsClose{key: "1012", code: 1012, received: received}
	}
	for _, tc := range []struct {
		name string
		by   *wsClose
		err  error
		want string
	}{
		{"the client closed", nil, frame(1000), "client"},
		{"the connection was lost", nil, lost, "dropped"},
		{"the client echoed the server's close", expired(-1), frame(1012), "1012"},
		{"it answered without a code", expired(-1), frame(1005), "1012"},
		{"it never answered", expired(-1), lost, "1012"},
		{"the closing handshake read the echo", expired(1012), nil, "1012"},
		{"the client's close came first", expired(-1), frame(1000), "client"},
		{"the closing handshake read the client's own close", expired(1000), nil, "client"},
		{"a scripted reset", &wsClose{key: "reset", received: -1}, nil, "reset"},
	} {
		if got := ending(tc.by, tc.err); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}
