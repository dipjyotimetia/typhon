package httpadapter

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// peerAcked reports how many data bytes the peer of a TCP connection has
// acknowledged (the kernel's tcpi_bytes_acked, which counts the SYN too).
func peerAcked(c net.Conn) (int64, bool) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return 0, false
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return 0, false
	}
	var acked int64
	found := false
	_ = rc.Control(func(fd uintptr) {
		ti, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err == nil && ti.Bytes_acked > 0 {
			acked, found = int64(ti.Bytes_acked)-1, true
		}
	})
	return acked, found
}
