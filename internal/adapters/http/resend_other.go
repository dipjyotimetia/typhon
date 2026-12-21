//go:build !linux

package httpadapter

import "net"

// peerAcked is not available off Linux: a request written to a connection
// the server then closed is not resent.
func peerAcked(net.Conn) (int64, bool) { return 0, false }
