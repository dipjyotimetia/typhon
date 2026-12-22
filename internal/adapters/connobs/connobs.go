// Package connobs counts what a protocol adapter did to get its
// connections: connections opened, TLS handshakes completed, resumed and
// failed, and dials abandoned. The phases of a request (httpobs) cannot
// say it: they carry only the dial a request waited for, and net/http
// finishes dials whose request took another connection.
package connobs

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"

	"google.golang.org/grpc/credentials"
)

// Counter names. A run records each as <adapter>.<name>, e.g.
// http.connections_opened.
const (
	// Opened counts TCP connections established, used or not.
	Opened = "connections_opened"
	// Started counts TLS handshakes begun. Those neither completed nor
	// failed were still waiting for the server when the run ended, or were
	// given up with the request that wanted them.
	Started = "tls_started"
	// Handshakes counts TLS handshakes completed, resumed ones included.
	Handshakes = "tls_handshakes"
	// Resumed counts the completed handshakes that resumed a session.
	Resumed = "tls_resumed"
	// Failed counts TLS handshakes that failed or timed out; one given up
	// (its context was cancelled) is neither.
	Failed = "tls_failed"
	// Abandoned counts dials given up before they opened a connection,
	// because the request they were for no longer needed one.
	Abandoned = "dials_abandoned"
	// HandshakeCPU sums the CPU time this process spent in TLS handshakes,
	// failed ones included, in nanoseconds: not the time they waited for
	// the peer or for a CPU. Only the HTTP adapter measures it, on Linux.
	HandshakeCPU = "tls_cpu_nanos"
)

// Nanos receives a time to add to a sum. A nil Nanos drops it.
type Nanos func(name string, d time.Duration)

// Add adds d to the sum called name.
func (n Nanos) Add(name string, d time.Duration) {
	if n != nil && d > 0 {
		n(name, d)
	}
}

// Counter receives the name of one event. A nil Counter drops it.
type Counter func(name string)

// Dialed counts the result of a TCP dial.
func (c Counter) Dialed(err error) {
	if c != nil && err == nil {
		c(Opened)
	}
}

// Handshaking counts the start of a TLS handshake.
func (c Counter) Handshaking() {
	if c != nil {
		c(Started)
	}
}

// Handshake counts the result of a TLS handshake.
func (c Counter) Handshake(cs tls.ConnectionState, err error) {
	if c == nil {
		return
	}
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			c(Failed)
		}
		return
	}
	c(Handshakes)
	if cs.DidResume {
		c(Resumed)
	}
}

// Abandon counts a dial given up.
func (c Counter) Abandon() {
	if c != nil {
		c(Abandoned)
	}
}

// Credentials wraps gRPC transport credentials so that their client
// handshakes are counted.
func (c Counter) Credentials(tc credentials.TransportCredentials) credentials.TransportCredentials {
	if c == nil {
		return tc
	}
	return countedCreds{TransportCredentials: tc, c: c}
}

type countedCreds struct {
	credentials.TransportCredentials
	c Counter
}

func (cc countedCreds) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	cc.c.Handshaking()
	conn, info, err := cc.TransportCredentials.ClientHandshake(ctx, authority, raw)
	var cs tls.ConnectionState
	if ti, ok := info.(credentials.TLSInfo); ok {
		cs = ti.State
	}
	cc.c.Handshake(cs, err)
	return conn, info, err
}

func (cc countedCreds) Clone() credentials.TransportCredentials {
	return countedCreds{TransportCredentials: cc.TransportCredentials.Clone(), c: cc.c}
}
