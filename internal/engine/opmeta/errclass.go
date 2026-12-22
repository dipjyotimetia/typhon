package opmeta

import "slices"

// Error classes: the Outcome.error_class values that the built-in adapters,
// the adapter host and the engine report, and that the verdict, the
// socket_errors counter and the pre-declared metric series read. They are
// strings in evidence and in metric labels, so their values never change.
const (
	// ClassAdapterFault is an adapter that broke its contract: it crashed,
	// returned no outcome, or failed in a way the target did not cause.
	ClassAdapterFault = "adapter_fault"
	// ClassCancelled is an operation whose context was cancelled.
	ClassCancelled = "cancelled"
	// ClassClosed is a WebSocket closed before the expected messages arrived.
	ClassClosed = "closed"
	// ClassCutOff is an operation still running at the hard end, cut off by
	// the run rather than by the target.
	ClassCutOff = "cut_off"
	// ClassEmpty is a receive that found no message.
	ClassEmpty = "empty"
	// ClassNoConnection is a send or receive with no open connection.
	ClassNoConnection = "no_connection"
	// ClassErrorFrame is a WebSocket receive that got a message matching
	// its failOn patterns: the server answered with an error.
	ClassErrorFrame = "error_frame"
	// ClassError is a failure with no more specific class.
	ClassError = "error"
	// ClassGeneratorFault is a failure on the load generator's side, such
	// as running out of sockets or file descriptors.
	ClassGeneratorFault = "generator_fault"
	// ClassHTTPStatus is an HTTP response whose status failed the step.
	ClassHTTPStatus = "http_status"
	// ClassOther is the label that error classes beyond the label
	// cardinality limit are folded into.
	ClassOther = "other"
	// ClassPanic is an adapter that panicked during the call.
	ClassPanic = "panic"
	// ClassProtocol is a peer that broke the protocol rather than the
	// connection: a WebSocket frame over the read limit, or a malformed or
	// out-of-order frame. It does not count towards socket_errors.
	ClassProtocol = "protocol"
	// ClassRejected is an operation the adapter refused before sending it:
	// an invalid payload, an unknown kind, or a host not on the allowlist.
	ClassRejected = "rejected"
	// ClassResourceExhausted is a gRPC RESOURCE_EXHAUSTED status.
	ClassResourceExhausted = "resource_exhausted"
	// ClassSocket is a socket-level failure. It counts towards socket_errors.
	ClassSocket = "socket"
	// ClassSubscribe is a subscription the adapter host could not open.
	ClassSubscribe = "subscribe"
	// ClassTimeout is an operation that ran out of time.
	ClassTimeout = "timeout"
	// ClassTransport is a connection or protocol failure below the
	// application (HTTP's fallback class). It counts towards socket_errors.
	ClassTransport = "transport"
	// ClassUnavailable is a gRPC UNAVAILABLE status.
	ClassUnavailable = "unavailable"
)

// FailureClasses returns the error classes a gate may name as
// ops.failed.<class>, in a new slice the caller may keep or change.
func FailureClasses() []string { return slices.Clone(failureClasses) }

var failureClasses = []string{
	ClassAdapterFault, ClassCancelled, ClassClosed, ClassCutOff, ClassEmpty,
	ClassNoConnection, ClassError, ClassErrorFrame, ClassGeneratorFault, ClassHTTPStatus,
	ClassOther, ClassPanic, ClassProtocol, ClassRejected, ClassResourceExhausted, ClassSocket,
	ClassSubscribe, ClassTimeout, ClassTransport, ClassUnavailable,
}

// SocketErrorClass reports whether an operation that failed with class
// counts towards the socket_errors counter.
func SocketErrorClass(class string) bool {
	switch class {
	case ClassTransport, ClassSocket, ClassGeneratorFault:
		return true
	}
	return false
}

// Unanswered reports whether an operation that failed with class went out
// (or tried to) and got no answer from the target: it timed out, was cut
// off, or its connection was refused or broke. ClassUnavailable is a gRPC
// server's own answer as well as an unreachable one; the class does not say
// which, so it counts as unanswered.
func Unanswered(class string) bool {
	switch class {
	case ClassTimeout, ClassCutOff, ClassTransport, ClassSocket, ClassUnavailable:
		return true
	}
	return false
}

// NeverSent reports whether an operation that failed with class never left
// the generator, or not for a reason of the target's: it says nothing about
// whether the target answers.
func NeverSent(class string) bool {
	switch class {
	case ClassAdapterFault, ClassCancelled, ClassGeneratorFault, ClassNoConnection, ClassPanic, ClassRejected, ClassSubscribe:
		return true
	}
	return false
}

// SentOps is the requests that left the generator: ops.total less those
// that failed on the generator's side (error class generator_fault, such
// as no free file descriptor or local port), which never reached the
// target. Achieved and sent rates count these, not ops.total.
func SentOps(counters map[string]uint64) uint64 {
	total := counters["ops.total"]
	return total - min(counters["ops.failed."+ClassGeneratorFault], total)
}
