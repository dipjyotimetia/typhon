//go:build !linux

package run

// wakeProbe is Linux only (a timerfd in the network poller). Elsewhere a
// Go timer would be the only stand-in, and its wake-up is rounded to the
// poller's millisecond, which would read as delay on an idle machine.
type wakeProbe struct{}

func newWakeProbe() (*wakeProbe, error) { return nil, nil }

func (*wakeProbe) run(func(int64)) {}

func (*wakeProbe) close() {}

func (*wakeProbe) now() int64 { return 0 }
