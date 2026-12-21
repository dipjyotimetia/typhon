package host_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/conformance/adapter/host"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/pkg/adapterkit"
)

// externalSocketEnv names the Unix socket of an echo adapter started
// outside this test, such as the TypeScript and Python SDK examples
// (sdk/typescript/examples/echo-adapter.ts, sdk/python/examples/echo_adapter.py).
// The SDK workflow (.github/workflows/sdk.yml) starts each one and sets it.
const externalSocketEnv = "TYPHON_CONFORMANCE_SOCKET"

// TestExternalEchoAdapter certifies an echo adapter in another language
// with both conformance kits: the scripted host (credits, cancel, stamps)
// and pkg/adapterkit. It is skipped unless TYPHON_CONFORMANCE_SOCKET is set.
func TestExternalEchoAdapter(t *testing.T) {
	socket := os.Getenv(externalSocketEnv)
	if socket == "" {
		t.Skipf("%s is not set", externalSocketEnv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	conn, err := host.DialUnix(ctx, socket)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := host.Run(ctx, host.RunOptions{Conn: conn}); err != nil {
		t.Fatalf("conformance host: %v", err)
	}

	echoes := func(payload string) func(*adapterv1.Outcome) error {
		return func(o *adapterv1.Outcome) error {
			if o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				return fmt.Errorf("status %v: %s", o.GetStatus(), o.GetErrorMessage())
			}
			var got struct {
				Echo string `json:"echo"`
			}
			if err := json.Unmarshal(o.GetCapturesJson(), &got); err != nil {
				return fmt.Errorf("captures %q: %w", o.GetCapturesJson(), err)
			}
			if want := base64.StdEncoding.EncodeToString([]byte(payload)); got.Echo != want {
				return fmt.Errorf("echo %q, want %q", got.Echo, want)
			}
			return nil
		}
	}
	cases := []adapterkit.Case{
		{Kind: "echo", Payload: []byte("a"), Check: echoes("a")},
		{Kind: "echo", Payload: []byte(`{"k":1}`), Check: echoes(`{"k":1}`)},
		{Kind: "nope", Payload: []byte("x"), Check: func(o *adapterv1.Outcome) error {
			if o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
				return fmt.Errorf("unknown kind: status %v, want REJECTED", o.GetStatus())
			}
			return nil
		}},
	}
	if err := adapterkit.Run(ctx, conn, cases); err != nil {
		t.Fatalf("adapterkit: %v", err)
	}
}
