package kafka

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/tlsconf"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const produceSchema = `{"type":"object","properties":{"topic":{"type":"string"},"key":{"type":"string"},"value":{"type":"string"},"value_b64":{"type":"string"},"acks":{"type":"string"}},"required":["topic"]}`

const consumeSchema = `{"type":"object","properties":{"topic":{"type":"string"},"group":{"type":"string"}},"required":["topic"]}`

// Phase names (engine/opmeta.Phases) a produce reports.
const (
	phBlocked = "blocked"
	phWaiting = "waiting"
)

// producePhases splits a produce that started at start and was answered at
// ack. With a broker that stamps acceptance (franz-go): blocked is start ->
// the client accepting the record (buffer space, partition metadata), and
// waiting is acceptance -> the broker's ack, which holds the linger, the
// write and the broker's work; a record never accepted is blocked
// throughout. franz-go writes records in batches, so no per-record sending
// time exists. The memory broker accepts and acknowledges at once: waiting
// only.
func producePhases(b Broker, start, accepted, ack int64) map[string]int64 {
	if st, ok := b.(interface{ stamps() bool }); !ok || !st.stamps() {
		return map[string]int64{phWaiting: max(ack-start, 0)}
	}
	if accepted < start || accepted > ack {
		return map[string]int64{phBlocked: max(ack-start, 0), phWaiting: 0}
	}
	return map[string]int64{phBlocked: accepted - start, phWaiting: ack - accepted}
}

// Server is the Kafka adapter as a typhon.adapter.v1 server: the adapter SDK's
// Execute loop (credits, cancels, deadlines, stats, sessions) around a
// handler that runs one produce at a time and serves consumes over
// Subscribe.
type Server struct {
	adapterv1.AdapterServiceServer
	h *handler
}

// Option configures a Server or handler made by New or NewHandler.
type Option func(*handler)

// WithThrottleHook sets fn to hear every throttle (quota) a broker imposes
// on the clients Prepare creates.
func WithThrottleHook(fn func(time.Duration)) Option {
	return func(h *handler) { h.onThrottle = fn }
}

// WithWrittenAfterDeadlineHook sets fn to hear every produce answered
// TIMEOUT although its record was written (acknowledged after the op's
// deadline, before the host gave up on it). The run counts those as
// completed after their timeout, as it does acknowledgements that arrive
// after the host's own timeout, so acknowledged records reconcile with the
// run's counts.
// fn gets the operation's op id as the host sent it.
func WithWrittenAfterDeadlineHook(fn func(opID uint64)) Option {
	return func(h *handler) { h.onWrittenLate = fn }
}

// New returns a sidecar server that uses b. A nil broker selects memory.
func New(b Broker, opts ...Option) *Server {
	h := newHandler(b, opts...)
	return &Server{AdapterServiceServer: adaptersdk.NewServer(h), h: h}
}

// NewHandler returns the Kafka adapter as an adaptersdk handler (it also
// serves Subscribe), for a sidecar that runs it with adaptersdk.Serve. A
// nil broker selects memory.
func NewHandler(b Broker, opts ...Option) adaptersdk.Handler {
	return newHandler(b, opts...)
}

// handler implements adaptersdk.Handler and adaptersdk.Subscriber.
type handler struct {
	mu      sync.Mutex
	broker  Broker
	mode    string
	secrets map[string]string
	shut    bool
	// acks is the producer's acks setting (adapters.kafka.acks); a
	// produce payload's acks must be empty or the same.
	acks string
	// onThrottle hears broker throttles (WithThrottleHook). Set before
	// the handler is shared; read under mu.
	onThrottle func(time.Duration)
	// onWrittenLate hears a TIMEOUT answer for a written record
	// (WithWrittenAfterDeadlineHook). Set before the handler is shared;
	// read under mu.
	onWrittenLate func(opID uint64)
}

var (
	_ adaptersdk.Handler    = (*handler)(nil)
	_ adaptersdk.Subscriber = (*handler)(nil)
)

func newHandler(b Broker, opts ...Option) *handler {
	if b == nil {
		b = NewMemory()
	}
	h := &handler{
		broker:  b,
		mode:    "memory",
		secrets: map[string]string{},
	}
	for _, o := range opts {
		if o != nil {
			o(h)
		}
	}
	return h
}

func (s *handler) Describe(context.Context) (*adapterv1.AdapterDescriptor, error) {
	return &adapterv1.AdapterDescriptor{
		Name:            "kafka",
		ContractVersion: contracts.Version,
		Kinds: []*adapterv1.OperationKind{
			{Name: "produce", InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_SEND, JsonSchema: produceSchema},
			{Name: "consume", InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_SUBSCRIBE, JsonSchema: consumeSchema},
		},
	}, nil
}

func (s *handler) Validate(_ context.Context, req *adapterv1.ValidateRequest) (*adapterv1.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv1.ValidateResponse{Problems: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv1.ValidateResponse{}, nil
}

func (s *handler) Prepare(_ context.Context, req *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	cfg := req.GetConfig()
	mode := strings.TrimSpace(cfg["broker"])
	if mode == "" {
		mode = "memory"
	}
	secrets := copyMap(req.GetSecrets())
	co, err := parseClientOptions(cfg)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}

	switch mode {
	case "memory":
		s.mu.Lock()
		if s.shut {
			s.mu.Unlock()
			return nil, status.Error(codes.FailedPrecondition, "shutdown")
		}
		s.secrets = secrets
		s.acks = co.acks
		var prev Broker
		if s.mode == "franz" {
			prev = s.broker
			s.broker = NewMemory()
			s.mode = "memory"
		}
		s.mu.Unlock()
		// A franz close can take seconds per consumer group; every
		// outcome takes s.mu to scrub, so close outside it.
		if prev != nil {
			_ = prev.Close()
		}
		return &adapterv1.PrepareResponse{}, nil
	case "franz":
		brokers := compactBrokers(strings.Split(cfg["brokers"], ","))
		if len(brokers) == 0 {
			s.mu.Lock()
			if !s.shut {
				s.secrets = secrets
			}
			s.mu.Unlock()
			return nil, status.Error(codes.FailedPrecondition, "brokers required for franz")
		}
		fc, err := franzConfig(brokers, cfg, secrets)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		s.mu.Lock()
		fc.OnThrottle = s.onThrottle
		s.mu.Unlock()
		next, err := NewFranz(fc)
		if err != nil {
			s.mu.Lock()
			if !s.shut {
				s.secrets = secrets
			}
			s.mu.Unlock()
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		s.mu.Lock()
		if s.shut {
			s.mu.Unlock()
			_ = next.Close()
			return nil, status.Error(codes.FailedPrecondition, "shutdown")
		}
		prev := s.broker
		s.broker = next
		s.mode = "franz"
		s.secrets = secrets
		s.acks = co.acks
		s.mu.Unlock()
		if prev != nil {
			_ = prev.Close()
		}
		return &adapterv1.PrepareResponse{}, nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "unknown broker")
	}
}

// franzConfig reads the TLS block and SASL settings: sasl.mechanism,
// sasl.username and the password from secret "sasl.password" (or config,
// for tests).
func franzConfig(brokers []string, cfg, secrets map[string]string) (FranzConfig, error) {
	fc := FranzConfig{Brokers: brokers, ClientID: strings.TrimSpace(cfg["client_id"])}
	co, err := parseClientOptions(cfg)
	if err != nil {
		return fc, err
	}
	fc.Producer, fc.Consumer = co.producer, co.consumer
	set, err := tlsconf.Parse(cfg)
	if err != nil {
		return fc, err
	}
	useTLS, err := tlsconf.Enabled(cfg, "tls", set.Configured)
	if err != nil {
		return fc, err
	}
	if useTLS {
		fc.TLS = set.Default()
	}
	if m := strings.TrimSpace(cfg["sasl.mechanism"]); m != "" {
		fc.SASLMechanism = m
		fc.SASLUser = cfg["sasl.username"]
		fc.SASLPassword = secrets["sasl.password"]
		if fc.SASLPassword == "" {
			fc.SASLPassword = cfg["sasl.password"]
		}
		if _, err := saslMechanism(fc.SASLMechanism, fc.SASLUser, fc.SASLPassword); err != nil {
			return fc, err
		}
	}
	return fc, nil
}

// Execute runs one produce. The SDK stamps dispatch, answers an op whose
// deadline passed before it ran TIMEOUT, and bounds the broker call by the
// op's deadline plus grace.
func (s *handler) Execute(ctx context.Context, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	if op.GetKind() != "produce" {
		return s.reject(op, "unknown kind"), nil
	}

	var payload struct {
		Topic    string `json:"topic"`
		Key      string `json:"key"`
		Value    string `json:"value"`
		ValueB64 string `json:"value_b64"`
		Acks     string `json:"acks"`
	}
	if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
		return s.reject(op, "invalid payload"), nil
	}
	if strings.TrimSpace(payload.Topic) == "" {
		return s.reject(op, "empty topic"), nil
	}
	s.mu.Lock()
	want := s.acks
	s.mu.Unlock()
	if want == "" {
		want = acksAll
	}
	// acks is the producer's (adapters.kafka.acks), not per record.
	if acks := strings.ToLower(strings.TrimSpace(payload.Acks)); acks != "" && acks != want {
		return s.reject(op, "acks must be empty or "+want+" (set it for the run with adapters.kafka.acks)"), nil
	}
	val := []byte(payload.Value)
	if payload.ValueB64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(payload.ValueB64)
		if err != nil {
			return s.reject(op, "invalid value_b64"), nil
		}
		val = decoded
	}

	s.mu.Lock()
	b := s.broker
	shut := s.shut
	s.mu.Unlock()
	if shut || b == nil {
		return s.reject(op, "broker closed"), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	stamp := &produceStamp{}
	sendStart := adaptersdk.MonoNano()
	rec, err := b.Produce(withProduceStamp(ctx, stamp), Record{Topic: payload.Topic, Key: payload.Key, Value: val})
	firstByte := adaptersdk.MonoNano()
	phases := producePhases(b, sendStart, stamp.accepted.Load(), firstByte)
	if err != nil {
		out := &adapterv1.Outcome{
			OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR,
			FirstByteTimeUnixNano: firstByte, CompleteTimeUnixNano: adaptersdk.MonoNano(),
			PhasesNano: phases,
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			out.Status = adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				out.Status = adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT
			}
			return out, nil
		}
		out.ErrorMessage = string(s.scrub([]byte(err.Error())))
		return out, nil
	}
	if want == acksNone {
		// No acknowledgement: the client's offset is a guess, not where
		// the broker wrote the record.
		rec.Offset = -1
	}
	// The record as produced: key and value (this adapter sets no
	// headers). The broker's acknowledgement is not visible.
	sent := int64(len(payload.Key) + len(val))

	completed := adaptersdk.MonoNano()
	// An acknowledged record was written, whenever the ack came. franz-go
	// cannot take back a record once it is in a produce request (one the
	// client may hold back for a broker's throttle), so cancelling the op
	// does not stop the write.
	//   - ctx ended: the host gave up on the op (it sent a Cancel, or the
	//     deadline and its grace passed) and already answered it TIMEOUT
	//     or CANCELLED. Answer OK: the host reports it as an op completed
	//     after its timeout (ops.completed_after_timeout), so the records
	//     written reconcile with ops.ok plus that count.
	//   - past the deadline, host still waiting: a timeout, which says the
	//     record was written, and is counted as completed after its
	//     timeout too (WithWrittenAfterDeadlineHook).
	if ctx.Err() == nil && adaptersdk.PastDeadline(op.GetDeadlineUnixNano()) {
		s.mu.Lock()
		hook := s.onWrittenLate
		s.mu.Unlock()
		if hook != nil {
			hook(op.GetOpId())
		}
		return &adapterv1.Outcome{
			OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT,
			ErrorMessage:          fmt.Sprintf("acknowledged after the deadline: the record was written (partition %d, offset %d)", rec.Partition, rec.Offset),
			FirstByteTimeUnixNano: firstByte, CompleteTimeUnixNano: completed,
			PhasesNano: phases, BytesSent: sent,
		}, nil
	}

	captures, err := json.Marshal(struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Offset    int64  `json:"offset"`
		Key       string `json:"key"`
	}{
		Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Key: rec.Key,
	})
	if err != nil {
		return s.reject(op, "capture"), nil
	}
	return &adapterv1.Outcome{
		OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK,
		CapturesJson:          s.scrub(captures),
		FirstByteTimeUnixNano: firstByte, CompleteTimeUnixNano: completed,
		PhasesNano: phases, BytesSent: sent,
	}, nil
}

// reject is a REJECTED outcome; the SDK stamps it.
func (s *handler) reject(op *adapterv1.Operation, message string) *adapterv1.Outcome {
	return &adapterv1.Outcome{
		OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
		ErrorMessage: string(s.scrub([]byte(message))),
	}
}

func (s *handler) Subscribe(req *adapterv1.SubscribeRequest, stream grpc.ServerStreamingServer[adapterv1.SubscribeResponse]) error {
	sub, err := parseSubscribe(req)
	if err != nil {
		return err
	}
	s.mu.Lock()
	b := s.broker
	shut := s.shut
	s.mu.Unlock()
	if shut || b == nil {
		return status.Error(codes.FailedPrecondition, "broker closed")
	}
	// The consume ends once the op has its count, so the broker stops
	// handing records to it: a record not taken stays with the group for
	// the next consume op instead of being consumed and dropped.
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	records, err := b.Consume(ctx, sub.topic, sub.group)
	if err != nil {
		return status.Error(codes.FailedPrecondition, string(s.scrub([]byte(err.Error()))))
	}
	matched := 0
	for matched < sub.count {
		select {
		case <-ctx.Done():
			return nil
		case rec, ok := <-records:
			if !ok {
				return nil
			}
			payload, err := json.Marshal(consumeEvent(rec))
			if err != nil {
				return status.Error(codes.Internal, "encode record")
			}
			payload = s.scrub(payload)
			// The host counts only events whose payload contains match
			// and skips the rest, so only those count here too.
			if len(sub.match) == 0 || bytes.Contains(payload, sub.match) {
				matched++
			}
			if err := stream.Send(&adapterv1.SubscribeResponse{
				SubscriptionId:      req.GetSubscriptionId(),
				Payload:             payload,
				ReceiveTimeUnixNano: adaptersdk.MonoNano(),
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// consumeJSON is a consume event's JSON. Value holds the record value as is
// when it is UTF-8 text; otherwise it holds it base64-encoded and
// ValueEncoding is "base64", since JSON would replace every invalid byte
// (as the http adapter's body and body_encoding).
type consumeJSON struct {
	Topic         string `json:"topic"`
	Partition     int32  `json:"partition"`
	Offset        int64  `json:"offset"`
	Key           string `json:"key"`
	Value         string `json:"value"`
	ValueEncoding string `json:"value_encoding,omitempty"`
}

func consumeEvent(rec Record) consumeJSON {
	ev := consumeJSON{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Key: rec.Key}
	if utf8.Valid(rec.Value) {
		ev.Value = string(rec.Value)
	} else {
		ev.Value = base64.StdEncoding.EncodeToString(rec.Value)
		ev.ValueEncoding = "base64"
	}
	return ev
}

func (s *handler) Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	s.mu.Lock()
	if s.shut {
		s.mu.Unlock()
		return &adapterv1.ShutdownResponse{}, nil
	}
	s.shut = true
	b := s.broker
	s.mu.Unlock()
	// Closed outside s.mu, as in Prepare: shut already turns new
	// produces and consumes away.
	if b != nil {
		_ = b.Close()
	}
	return &adapterv1.ShutdownResponse{}, nil
}

// subscription is a consume's channel and filter_json (the op payload).
type subscription struct {
	topic string
	group string
	// count is how many matching events the op takes (default 1).
	count int
	// match, when set, is the substring an event payload must contain to
	// count, as the host applies it.
	match []byte
}

func parseSubscribe(req *adapterv1.SubscribeRequest) (subscription, error) {
	const prefix = "kafka:"
	channel := req.GetChannel()
	if !strings.HasPrefix(channel, prefix) || len(channel) == len(prefix) {
		return subscription{}, status.Error(codes.InvalidArgument, "channel must be kafka:<topic>")
	}
	sub := subscription{topic: channel[len(prefix):], group: "default", count: 1}
	raw := bytesTrim(req.GetFilterJson())
	if len(raw) == 0 {
		return sub, nil
	}
	var filter struct {
		Group string `json:"group"`
		Count int    `json:"count"`
		Match string `json:"match"`
	}
	if err := json.Unmarshal(raw, &filter); err != nil {
		return subscription{}, status.Error(codes.InvalidArgument, "filter_json")
	}
	if strings.TrimSpace(filter.Group) != "" {
		sub.group = filter.Group
	}
	if filter.Count > 0 {
		sub.count = filter.Count
	}
	if filter.Match != "" {
		sub.match = []byte(filter.Match)
	}
	return sub, nil
}

func bytesTrim(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

// scrub removes retained secret values from adapter-visible bytes.
func (s *handler) scrub(in []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := string(in)
	for _, secret := range s.secrets {
		if secret == "" {
			continue
		}
		out = strings.ReplaceAll(out, secret, "")
	}
	return []byte(out)
}

func copyMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}
