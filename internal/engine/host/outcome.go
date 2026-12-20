package host

import (
	"context"
	"errors"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// unixDeadlineFloor is the smallest DeadlineMono treated as a Unix-nano
// timestamp. Smaller values are monotonic offsets from another clock and are
// left to the caller's context.
const unixDeadlineFloor int64 = 1_000_000_000_000_000_000

func operationFrom(req port.ExecuteRequest) *adapterv1.Operation {
	return &adapterv1.Operation{
		OpId:             req.OpID,
		Kind:             req.Kind,
		Payload:          req.Payload,
		DeadlineUnixNano: req.DeadlineMono,
		Captures:         req.Captures,
		TraceContext:     req.Trace,
	}
}

// applyDeadline cancels ctx when deadlineMono passes on clock, then adds grace.
// A nil clock keeps the historical Unix-nano behavior for deadlines at or
// above unixDeadlineFloor and ignores smaller monotonic offsets.
func noCancel() {}

func applyDeadline(ctx context.Context, deadlineMono int64, grace time.Duration, clock port.Clock) (context.Context, context.CancelFunc) {
	if deadlineMono <= 0 {
		return ctx, noCancel
	}
	if clock == nil {
		if deadlineMono < unixDeadlineFloor {
			return ctx, func() {}
		}
		return context.WithDeadline(ctx, time.Unix(0, deadlineMono).Add(grace))
	}
	remain := max(time.Duration(deadlineMono-clock.Mono())+grace, 0)
	// The interpreter already bounds the call by the op's timeout. A
	// second timer and context for the same deadline cost an allocation,
	// a timer and a child registration on the parent per op, so keep the
	// caller's context when it already ends no later than this.
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= remain {
		return ctx, noCancel
	}
	return context.WithTimeout(ctx, remain)
}

func outcomeFromCtx(ctx context.Context, req port.ExecuteRequest, clock port.Clock) *adapterv1.Outcome {
	return outcomeFromCtxAt(ctx, req, clock, 0)
}

// outcomeFromCtxAt is the outcome of an op whose context ended. dispatched
// is when the op was handed to the adapter on the host clock; zero means it
// never was (it ended while waiting for a credit or a stream), and the end
// time is used. Keeping the real dispatch time makes a timeout show up as
// service time, not as scheduler lag with a service time of zero.
func outcomeFromCtxAt(ctx context.Context, req port.ExecuteRequest, clock port.Clock, dispatched int64) *adapterv1.Outcome {
	st := adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED
	class := opmeta.ClassCancelled
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		st = adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT
		class = opmeta.ClassTimeout
	}
	msg := "context done"
	if err := ctx.Err(); err != nil {
		msg = err.Error()
	}
	now := monoNow(clock)
	if dispatched <= 0 || dispatched > now {
		dispatched = now
	}
	return &adapterv1.Outcome{
		OpId:                 req.OpID,
		Status:               st,
		ErrorClass:           class,
		ErrorMessage:         msg,
		DispatchTimeUnixNano: dispatched,
		CompleteTimeUnixNano: now,
	}
}

func faultOutcome(req port.ExecuteRequest, msg string, clock port.Clock) *adapterv1.Outcome {
	return faultOutcomeAt(req, msg, clock, 0)
}

// faultOutcomeAt is an adapter fault for an op dispatched at dispatched
// (zero: never dispatched, use the fault time).
func faultOutcomeAt(req port.ExecuteRequest, msg string, clock port.Clock, dispatched int64) *adapterv1.Outcome {
	now := monoNow(clock)
	if dispatched <= 0 || dispatched > now {
		dispatched = now
	}
	return &adapterv1.Outcome{
		OpId:                 req.OpID,
		Status:               adapterv1.OutcomeStatus_OUTCOME_STATUS_ADAPTER_FAULT,
		ErrorClass:           opmeta.ClassAdapterFault,
		ErrorMessage:         msg,
		DispatchTimeUnixNano: dispatched,
		CompleteTimeUnixNano: now,
	}
}

// monoNow reads clock, or wall-clock Unix nanos when clock is nil.
func monoNow(clock port.Clock) int64 {
	if clock != nil {
		return clock.Mono()
	}
	return time.Now().UnixNano()
}

// rebase moves an outcome's timestamps onto the host clock when the adapter
// stamped them from a different clock. before and after bracket the call on
// the host clock. Stamps that already fall inside the bracket are kept, so
// adapters that share the host clock (and their pool or queue waits) are left
// alone. Otherwise every stamp is shifted by one delta that puts completion at
// after, which keeps the adapter's measured durations intact.
func rebase(out *adapterv1.Outcome, before, after int64) {
	if out == nil || before <= 0 || after < before {
		return
	}
	d, c := out.GetDispatchTimeUnixNano(), out.GetCompleteTimeUnixNano()
	if d == 0 && c == 0 {
		return
	}
	if c == 0 {
		c = d
	}
	if d == 0 {
		d = c
	}
	if d >= before && c <= after && d <= c {
		return
	}
	delta := after - c
	shift := func(v int64) int64 {
		if v == 0 {
			return 0
		}
		v += delta
		if v < before {
			v = before
		}
		if v > after {
			v = after
		}
		return v
	}
	out.DispatchTimeUnixNano = shift(out.GetDispatchTimeUnixNano())
	out.FirstByteTimeUnixNano = shift(out.GetFirstByteTimeUnixNano())
	out.CompleteTimeUnixNano = shift(out.GetCompleteTimeUnixNano())
}

// stamp fills a missing dispatch/complete bracket from clock and keeps
// completed >= dispatched. Adapters that already set the fields are left
// alone aside from that ordering clamp. An outcome with no status
// (OUTCOME_STATUS_UNSPECIFIED) becomes an ADAPTER_FAULT of class
// status_unspecified: a missing status must never count as a success.
func stamp(out *adapterv1.Outcome, opID uint64, clock port.Clock) *adapterv1.Outcome {
	if out == nil {
		out = &adapterv1.Outcome{OpId: opID, Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}
	}
	if out.OpId == 0 {
		out.OpId = opID
	}
	if out.Status == adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED {
		out.Status = adapterv1.OutcomeStatus_OUTCOME_STATUS_ADAPTER_FAULT
		out.ErrorClass = port.StatusUnspecifiedClass
		if out.ErrorMessage == "" {
			out.ErrorMessage = "adapter returned an outcome with no status"
		}
	}
	now := monoNow(clock)
	if out.DispatchTimeUnixNano == 0 {
		out.DispatchTimeUnixNano = now
	}
	if out.CompleteTimeUnixNano == 0 {
		out.CompleteTimeUnixNano = monoNow(clock)
	}
	if out.CompleteTimeUnixNano < out.DispatchTimeUnixNano {
		out.CompleteTimeUnixNano = out.DispatchTimeUnixNano
	}
	return out
}
