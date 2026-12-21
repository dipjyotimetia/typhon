package sqladapter

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/pkg/adapterkit"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// The adapter passes the conformance kit when the kit's Prepare carries
// the driver and DSN the adapter needs.
func TestPassesConformanceKit(t *testing.T) {
	db := &fakeDB{}
	var gotDSN string
	a := New(Options{Open: func(_, dsn string) (*sql.DB, error) {
		gotDSN = dsn
		return sql.OpenDB(connector{db}), nil
	}})

	lis := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- adaptersdk.Serve(ctx, lis, a) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		cancel()
		<-served
	})

	runCtx, runCancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer runCancel()
	err = adapterkit.Run(runCtx, conn, []adapterkit.Case{
		{Kind: KindQuery, Payload: []byte(`{"sql":"SELECT ROWS 2"}`)},
		{Kind: KindExec, Payload: []byte(`{"sql":"INSERT x"}`)},
		{Kind: KindQuery, Payload: []byte(`{"sql":"FAIL"}`), Check: func(o *adapterv1.Outcome) error {
			if o.GetStatus() == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				return errors.New("FAIL reported ok")
			}
			return nil
		}},
	},
		adapterkit.WithPrepareConfig(map[string]string{"driver": "fake"}),
		adapterkit.WithPrepareSecrets(map[string]string{"dsn": "user:pw@fake"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotDSN != "user:pw@fake" {
		t.Fatalf("Open got dsn %q, want the secret", gotDSN)
	}
}
