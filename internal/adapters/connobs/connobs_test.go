package connobs_test

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
)

func TestCounter(t *testing.T) {
	got := map[string]int{}
	c := connobs.Counter(func(name string) { got[name]++ })
	c.Dialed(nil)
	c.Dialed(errors.New("refused"))
	c.Handshake(tls.ConnectionState{}, nil)
	c.Handshake(tls.ConnectionState{DidResume: true}, nil)
	c.Handshake(tls.ConnectionState{}, errors.New("bad certificate"))
	c.Handshaking()
	c.Handshake(tls.ConnectionState{}, context.Canceled) // given up, not failed
	c.Abandon()
	for name, want := range map[string]int{connobs.Opened: 1, connobs.Handshakes: 2, connobs.Resumed: 1, connobs.Failed: 1, connobs.Started: 1, connobs.Abandoned: 1} {
		if got[name] != want {
			t.Errorf("%s %d, want %d", name, got[name], want)
		}
	}
	connobs.Counter(nil).Dialed(nil) // no counter: no panic
}
