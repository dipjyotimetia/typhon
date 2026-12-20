package kafka

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/tlsconf/tlstest"
	"github.com/twmb/franz-go/pkg/kfake"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// stuckBroker never finishes a produce until its context ends.
type stuckBroker struct{}

func (stuckBroker) Produce(ctx context.Context, _ Record) (Record, error) {
	<-ctx.Done()
	return Record{}, ctx.Err()
}
func (stuckBroker) Consume(ctx context.Context, _, _ string) (<-chan Record, error) {
	return make(chan Record), nil
}
func (stuckBroker) Close() error { return nil }

// Regression (A9): the op deadline bounds the broker call itself, so an op
// ends (TIMEOUT) at its deadline plus grace even with no Cancel frame.
func TestProduceHonoursOpDeadline(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	s := New(stuckBroker{})
	adapterv1.RegisterAdapterServiceServer(srv, s)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: 1}}})
	body, _ := json.Marshal(map[string]string{"topic": "t", "value": "v"})
	deadline := time.Now().Add(100 * time.Millisecond).UnixNano()
	_ = stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: 1, Kind: "produce", Payload: body, DeadlineUnixNano: deadline,
	}}})
	for {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatalf("no outcome before the stream ended: %v", err)
		}
		if out := fr.GetOutcome(); out != nil {
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT {
				t.Fatalf("status %s", out.GetStatus())
			}
			return
		}
	}
}

// Regression (H8): the franz broker speaks TLS (with a private CA) and SASL
// SCRAM to a real Kafka protocol implementation.
func TestFranzTLSAndSASL(t *testing.T) {
	pki := tlstest.New(t)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"),
		kfake.TLS(pki.ServerConfig(false)),
		kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-256", "load", "s3cret"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	s := New(nil)
	cfg := map[string]string{
		"broker":         "franz",
		"brokers":        cluster.ListenAddrs()[0],
		"tls.ca_file":    pki.CAFile,
		"sasl.mechanism": "SCRAM-SHA-256",
		"sasl.username":  "load",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := s.Prepare(ctx, &adapterv1.PrepareRequest{Config: cfg, Secrets: map[string]string{"sasl.password": "s3cret"}}); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer s.Shutdown(ctx, &adapterv1.ShutdownRequest{})
	s.h.mu.Lock()
	b := s.h.broker
	s.h.mu.Unlock()
	if _, err := b.Produce(ctx, Record{Topic: "orders", Value: []byte("x")}); err != nil {
		t.Fatalf("produce over TLS+SASL: %v", err)
	}

	bad := New(nil)
	pctx, pcancel := context.WithTimeout(ctx, 3*time.Second)
	defer pcancel()
	if _, err := bad.Prepare(pctx, &adapterv1.PrepareRequest{Config: cfg, Secrets: map[string]string{"sasl.password": "wrong"}}); err == nil {
		bad.h.mu.Lock()
		bb := bad.h.broker
		bad.h.mu.Unlock()
		if _, err := bb.Produce(pctx, Record{Topic: "orders", Value: []byte("x")}); err == nil {
			t.Fatal("produce with a wrong SASL password succeeded")
		}
		_, _ = bad.Shutdown(ctx, &adapterv1.ShutdownRequest{})
	}
	for _, m := range []string{"GSSAPI"} {
		c := map[string]string{"broker": "franz", "brokers": "127.0.0.1:1", "sasl.mechanism": m, "sasl.username": "u"}
		if _, err := New(nil).Prepare(ctx, &adapterv1.PrepareRequest{Config: c}); err == nil {
			t.Fatalf("mechanism %s accepted", m)
		}
	}
}
