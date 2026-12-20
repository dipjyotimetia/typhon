//go:build !linux

package ws

import "net"

// rxConn is a connection that knows its reads' kernel receive time. Only
// Linux has one; elsewhere reads are stamped when they return.
type rxConn struct{ net.Conn }

func stampConn(c net.Conn) net.Conn { return c }

func (c *rxConn) arrivedAt(now func() int64) int64 { return now() }
