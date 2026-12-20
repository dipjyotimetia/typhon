// Package pbtime converts between the int64 Unix nanoseconds and
// time.Duration values the engine uses and the google.protobuf.Timestamp
// and Duration messages of typhon.worker.v1.
//
// Zero maps to an unset message and back, so a field whose zero value meant
// "unset" or "use the default" keeps that meaning, and every conversion is
// exact at nanosecond precision.
package pbtime

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Timestamp returns the instant unixNano nanoseconds after the Unix epoch,
// or nil when unixNano is zero.
func Timestamp(unixNano int64) *timestamppb.Timestamp {
	if unixNano == 0 {
		return nil
	}
	return timestamppb.New(time.Unix(0, unixNano))
}

// UnixNano returns ts as nanoseconds since the Unix epoch, or zero when ts
// is nil. Like time.Time.UnixNano, an instant outside the int64 range
// wraps.
func UnixNano(ts *timestamppb.Timestamp) int64 {
	if ts == nil {
		return 0
	}
	return ts.GetSeconds()*int64(time.Second) + int64(ts.GetNanos())
}

// Duration returns d as a message, or nil when d is zero.
func Duration(d time.Duration) *durationpb.Duration {
	if d == 0 {
		return nil
	}
	return durationpb.New(d)
}

// AsDuration returns d as a time.Duration, or zero when d is nil. A
// duration outside the time.Duration range saturates.
func AsDuration(d *durationpb.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.AsDuration()
}
