package echo

import (
	"context"
	"net"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// An echo outcome reports the payload as sent and received, on the
// outcome's byte fields (an out-of-process adapter cannot reach opmeta).
func TestOutcomeBytes(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	NewServer().Register(srv)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: 1}}}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: 1, Kind: "echo", Payload: []byte("hello")}}}); err != nil {
		t.Fatal(err)
	}
	for {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if out := fr.GetOutcome(); out != nil {
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK || out.GetBytesSent() != 5 || out.GetBytesReceived() != 5 {
				t.Fatalf("status %s bytes sent=%d recv=%d", out.GetStatus(), out.GetBytesSent(), out.GetBytesReceived())
			}
			return
		}
	}
}
