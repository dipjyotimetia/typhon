//go:build linux

package run

import (
	"os"

	"golang.org/x/sys/unix"
)

// wakeProbe is a timerfd registered with Go's network poller: when it
// expires the kernel makes it readable, as the kernel makes a socket
// readable when a response arrives, and the goroutine blocked reading it
// is woken the same way (by a thread blocked in the poller, or by the
// next P that polls once its run queue is empty).
type wakeProbe struct {
	f *os.File
}

func newWakeProbe() (*wakeProbe, error) {
	fd, err := unix.TimerfdCreate(unix.CLOCK_MONOTONIC, unix.TFD_NONBLOCK|unix.TFD_CLOEXEC)
	if err != nil {
		return nil, err
	}
	// A non-blocking descriptor: os.NewFile registers it with the poller.
	return &wakeProbe{f: os.NewFile(uintptr(fd), "typhon-wake-probe")}, nil
}

// run arms the timer for an absolute time, waits for it to be readable
// and passes that time on, until close.
func (p *wakeProbe) run(deliver func(due int64)) {
	raw, err := p.f.SyscallConn()
	if err != nil {
		return
	}
	var buf [8]byte
	due := monoNow() + wakeProbeInterval()
	for {
		var armErr error
		if err := raw.Control(func(fd uintptr) {
			spec := unix.ItimerSpec{Value: unix.NsecToTimespec(due)}
			armErr = unix.TimerfdSettime(int(fd), unix.TFD_TIMER_ABSTIME, &spec, nil)
		}); err != nil || armErr != nil {
			return
		}
		if _, err := p.f.Read(buf[:]); err != nil {
			return
		}
		deliver(due)
		due = monoNow() + wakeProbeInterval()
	}
}

func (p *wakeProbe) close() { _ = p.f.Close() }

// now is the clock the due times are on.
func (*wakeProbe) now() int64 { return monoNow() }

// monoNow is CLOCK_MONOTONIC, the timer's clock, in nanoseconds.
func monoNow() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return 0
	}
	return ts.Nano()
}
