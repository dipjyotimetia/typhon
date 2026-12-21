//go:build linux

package ws

import (
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// rxConn is a TCP connection whose reads take the kernel's receive time
// of the data they return (SO_TIMESTAMPNS): when the segment reached
// the host, not when a goroutine got to read it. A generator short of a
// free P, or one the netpoller polled late, saw a reply milliseconds
// after it arrived, and stamping the reply when the reader ran put that
// delay into the latency (round 2, finding 4: 12 ms reported at p99
// against 2.1 ms on the wire).
type rxConn struct {
	*net.TCPConn
	raw syscall.RawConn
	oob [64]byte
	// last is the kernel receive time (CLOCK_REALTIME, ns) of the latest
	// read that returned data, 0 before one has.
	last atomic.Int64
}

// stampConn returns c with receive timestamps on, or c itself when it is
// not a TCP connection or the kernel refuses them.
func stampConn(c net.Conn) net.Conn {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return c
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		return c
	}
	var serr error
	if err := raw.Control(func(fd uintptr) {
		serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TIMESTAMPNS, 1)
	}); err != nil || serr != nil {
		return c
	}
	return &rxConn{TCPConn: tc, raw: raw}
}

// Read reads with recvmsg, keeping the receive time the kernel attaches.
// It honours the connection's deadlines as net.TCPConn.Read does.
func (c *rxConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	var (
		n, oobn int
		rerr    error
	)
	err := c.raw.Read(func(fd uintptr) bool {
		n, oobn, _, _, rerr = unix.Recvmsg(int(fd), b, c.oob[:], 0)
		return rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK
	})
	if err == nil {
		err = rerr
	}
	if err != nil {
		if n < 0 {
			n = 0
		}
		return n, &net.OpError{Op: "read", Net: "tcp", Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: err}
	}
	if n == 0 {
		return 0, io.EOF
	}
	// A read without a stamp clears the last one, so a reply is never
	// dated by an earlier read's stamp.
	c.last.Store(rxTime(c.oob[:oobn]))
	return n, nil
}

// rxTime is the SCM_TIMESTAMPNS time in oob, or 0.
func rxTime(oob []byte) int64 {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return 0
	}
	for _, m := range msgs {
		if m.Header.Level == unix.SOL_SOCKET && m.Header.Type == unix.SCM_TIMESTAMPNS && len(m.Data) >= int(unsafe.Sizeof(unix.Timespec{})) {
			ts := (*unix.Timespec)(unsafe.Pointer(&m.Data[0]))
			return ts.Nano()
		}
	}
	return 0
}

// maxRxAge bounds how old a kernel stamp may be and still be used: past
// it (a clock step, or a stamp left from an earlier read) the read is
// stamped when it returned.
const maxRxAge = 10 * time.Second

// arrivedAt is when the data of the latest read reached the host, on
// the timeline of now; now() when there is no usable kernel stamp. The
// wall clock is read before now, so a pause between the two readings can
// only move the arrival later, never earlier than it was.
func (c *rxConn) arrivedAt(now func() int64) int64 {
	k := c.last.Load()
	if k <= 0 {
		return now()
	}
	age := time.Now().UnixNano() - k
	n := now()
	if age < 0 || age > int64(maxRxAge) {
		return n
	}
	return max(n-age, 1)
}

// WriteTo copies through Read, so the receive times are kept: the
// promoted net.TCPConn.WriteTo would read the socket around it.
func (c *rxConn) WriteTo(w io.Writer) (int64, error) {
	return io.Copy(w, struct{ io.Reader }{c})
}
