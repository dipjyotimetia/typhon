package httpadapter

import (
	"context"
	"fmt"
	nethttp "net/http"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// New connections of the shared pool resume its TLS sessions. A perUser
// user resumes its own but not another's, unless the plan says the users
// are returning ones (shared).
func TestSessionResumption(t *testing.T) {
	var resumed int
	srv, _, ca := tlsTarget(t, func(_ nethttp.ResponseWriter, r *nethttp.Request) {
		if r.TLS.DidResume {
			resumed++
		}
	})
	for _, c := range []struct {
		mode, resume string
		want         int // of 2 users with 3 connections each
	}{
		{"shared", "", 5},
		{"shared", "off", 0},
		{"per_user", "", 4},
		{"per_user", "shared", 5},
		{"per_user", "off", 0},
	} {
		resumed = 0
		counts := &connCounts{}
		cfg := map[string]string{"tls.ca_file": ca, "http2": "false", "transport_shards": "1", "connection_mode": c.mode}
		if c.resume != "" {
			cfg["tls.session_resumption"] = c.resume
		}
		a := prepared(t, counts, cfg)
		for u := range 2 {
			ctx := opmeta.WithConnGroup(context.Background(), fmt.Sprintf("u-%d", u))
			for range 3 {
				out, err := a.Execute(ctx, "j", &adapterv1.Operation{OpId: 1, Kind: "get",
					Payload: []byte(`{"url":"` + srv.URL + `","headers":{"Connection":"close"}}`)})
				if err != nil || out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
					t.Fatalf("out %v err %v", out, err)
				}
			}
		}
		if resumed != c.want || counts.get(connobs.Resumed) != c.want || counts.get(connobs.Handshakes) != 6 {
			t.Errorf("%s, resumption %q: server resumed %d, want %d; counts %v", c.mode, c.resume, resumed, c.want, counts.n)
		}
	}
}
