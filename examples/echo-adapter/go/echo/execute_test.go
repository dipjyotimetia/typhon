package echo

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func executeStream(t *testing.T) grpc.BidiStreamingClient[adapterv1.ExecuteRequest, adapterv1.ExecuteResponse] {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	NewServer().Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

// outcomes reads until n outcomes arrived, keyed by op id.
func outcomes(t *testing.T, stream grpc.BidiStreamingClient[adapterv1.ExecuteRequest, adapterv1.ExecuteResponse], n int) map[uint64]*adapterv1.Outcome {
	t.Helper()
	got := map[uint64]*adapterv1.Outcome{}
	for len(got) < n {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatalf("after %d outcomes: %v", len(got), err)
		}
		if out := fr.GetOutcome(); out != nil {
			got[out.GetOpId()] = out
		}
	}
	return got
}

// Regression: deadlines are Unix nanoseconds (the engine's clock), so an
// op whose deadline has passed is answered TIMEOUT. Echo compared them
// with its own process clock and never timed out.
func TestPastDeadlineTimesOut(t *testing.T) {
	stream := executeStream(t)
	send := func(f *adapterv1.ExecuteRequest) {
		t.Helper()
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: 3}}})
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: 1, Kind: "echo", Payload: []byte("late"), DeadlineUnixNano: time.Now().Add(-time.Second).UnixNano(),
	}}})
	// slow takes 200ms, past a 50ms deadline.
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: 2, Kind: "echo", Payload: []byte("slow"), DeadlineUnixNano: time.Now().Add(50 * time.Millisecond).UnixNano(),
	}}})
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: 3, Kind: "echo", Payload: []byte("on time"), DeadlineUnixNano: time.Now().Add(time.Minute).UnixNano(),
	}}})
	got := outcomes(t, stream, 3)
	for id, want := range map[uint64]adapterv1.OutcomeStatus{1: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, 2: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, 3: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK} {
		if st := got[id].GetStatus(); st != want {
			t.Errorf("op %d status %s, want %s", id, st, want)
		}
	}
}

// registrar captures the server a Register call registers.
type registrar struct{ impl any }

func (r *registrar) RegisterService(_ *grpc.ServiceDesc, impl any) { r.impl = impl }

// serialStream is an Execute stream that records two Sends overlapping.
type serialStream struct {
	grpc.ServerStream
	ctx     context.Context
	in      chan *adapterv1.ExecuteRequest
	inSend  atomic.Int32
	overlap atomic.Bool
	n       atomic.Int32
	want    int32
	done    chan struct{}
}

func (s *serialStream) Context() context.Context { return s.ctx }

func (s *serialStream) Recv() (*adapterv1.ExecuteRequest, error) {
	f, ok := <-s.in
	if !ok {
		return nil, io.EOF
	}
	return f, nil
}

func (s *serialStream) Send(f *adapterv1.ExecuteResponse) error {
	if s.inSend.Add(1) > 1 {
		s.overlap.Store(true)
	}
	time.Sleep(200 * time.Microsecond)
	s.inSend.Add(-1)
	if f.GetOutcome() != nil && s.n.Add(1) == s.want {
		close(s.done)
	}
	return nil
}

// Regression: grpc-go allows one Send at a time on a stream, but echo sent
// each outcome from its op's goroutine with no lock.
func TestOutcomesSentOneAtATime(t *testing.T) {
	var r registrar
	NewServer().Register(&r)
	srv := r.impl.(adapterv1.AdapterServiceServer)

	const n = 50
	s := &serialStream{ctx: t.Context(), in: make(chan *adapterv1.ExecuteRequest, n+1), want: n, done: make(chan struct{})}
	s.in <- &adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: n}}}
	for i := uint64(1); i <= n; i++ {
		s.in <- &adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: i, Kind: "echo", Payload: []byte("x")}}}
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Execute(s) }()
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%d of %d outcomes", s.n.Load(), n)
	}
	close(s.in)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if s.overlap.Load() {
		t.Fatal("two Sends ran at once on one stream")
	}
}
