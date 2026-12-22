// Package connobs counts what a protocol adapter did to get its
// connections: connections opened, TLS handshakes completed, resumed and
// failed, and dials abandoned. The phases of a request (httpobs) cannot
// say it: they carry only the dial a request waited for, and net/http
// finishes dials whose request took another connection.
package connobs

import (
	"context"
	"crypto/tls"
	"net"

	"google.golang.org/grpc/credentials"
)

// Counter names. A run records each as <adapter>.<name>, e.g.
// http.connections_opened.
const (
	// Opened counts TCP connections established, used or not.
	Opened = "connections_opened"
	// Handshakes counts TLS handshakes completed, resumed ones included.
	Handshakes = "tls_handshakes"
	// Resumed counts the completed handshakes that resumed a session.
	Resumed = "tls_resumed"
	// Failed counts TLS handshakes that failed or timed out.
	Failed = "tls_failed"
	// Abandoned counts dials given up before they opened a connection,
	// because the request they were for no longer needed one.
	Abandoned = "dials_abandoned"
)

// Counter receives the name of one event. A nil Counter drops it.
type Counter func(name string)

// Dialed counts the result of a TCP dial.
func (c Counter) Dialed(err error) {
	if c != nil && err == nil {
		c(Opened)
	}
}

// Handshake counts the result of a TLS handshake.
func (c Counter) Handshake(cs tls.ConnectionState, err error) {
	if c == nil {
		return
	}
	if err != nil {
		c(Failed)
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
