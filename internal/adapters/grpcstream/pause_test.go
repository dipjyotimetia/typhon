package grpcstream

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// Regression (round 2, finding 11): a stream can pause between messages,
// and reports how many messages it sent and received.
func TestPauseAndMessageCounts(t *testing.T) {
	addr := startEcho(t)
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)
	run := func(p map[string]any) (*adapterv1.Outcome, *opmeta.Op, time.Duration) {
		t.Helper()
		p["target"] = addr
		raw, _ := json.Marshal(p)
		meta := &opmeta.Op{}
		start := time.Now()
		out, err := a.Execute(opmeta.With(ctx, meta), "s", &adapterv1.Operation{OpId: 9, Kind: "bidi", Payload: raw})
		if err != nil {
			t.Fatal(err)
		}
		return out, meta, time.Since(start)
	}
	msgs := []string{"a", "b", "c", "d"}
	out, meta, took := run(map[string]any{"messages": msgs, "pause": "40ms"})
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("%s %s", out.GetStatus(), out.GetErrorMessage())
	}
	if took < 120*time.Millisecond {
		t.Fatalf("3 pauses of 40ms took %v", took)
	}
	if s, r := meta.Messages(); s != 4 || r != 4 {
		t.Fatalf("messages %d/%d", s, r)
	}
	for _, mode := range []string{"client", "server"} {
		_, meta, _ = run(map[string]any{"messages": msgs, "mode": mode, "pause": "1ms-2ms"})
		s, r := meta.Messages()
		if mode == "client" && s != 4 || mode == "server" && s != 1 || r < 1 {
			t.Fatalf("%s: messages %d/%d", mode, s, r)
		}
	}
	// A pause longer than the step's timeout ends the stream as a timeout.
	tctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	raw, _ := json.Marshal(map[string]any{"target": addr, "messages": msgs, "pause": "10s"})
	out, err := a.Execute(tctx, "s", &adapterv1.Operation{OpId: 1, Kind: "bidi", Payload: raw})
	if err != nil || out.GetErrorClass() != "timeout" {
		t.Fatalf("timeout: %v %s %s", err, out.GetErrorClass(), out.GetErrorMessage())
	}
	out, _, _ = run(map[string]any{"messages": msgs, "pause": "fast"})
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("bad pause: %s", out.GetStatus())
	}
}

func TestParsePause(t *testing.T) {
	for _, ok := range []string{"", "0s", "20ms", "10ms-50ms", " 1s - 1s "} {
		if _, err := parsePause(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"x", "-1s", "50ms-10ms", "2h", "1s-2h"} {
		if _, err := parsePause(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	p, _ := parsePause("10ms-20ms")
	p.seed = 7
	q := p
	for range 100 {
		d := p.next()
		if d < 10*time.Millisecond || d > 20*time.Millisecond || d != q.next() {
			t.Fatalf("draw %v not in range or not seeded", d)
		}
	}
}

// A step that sets payload fields beside its JSON url compiles to
// {"url": "<json>", ...}: the url's JSON is the request and the fields
// override it; a plain url is the target.
func TestDecodePayloadWrapped(t *testing.T) {
	p, err := decodePayload([]byte(`{"url":"{\"target\":\"h:1\",\"messages\":[\"a\"],\"pause\":\"1s\"}","pause":"5ms","mode":"client"}`))
	if err != nil || p.Target != "h:1" || len(p.Messages) != 1 || p.Pause != "5ms" || p.Mode != "client" {
		t.Fatalf("%+v %v", p, err)
	}
	if p, err := decodePayload([]byte(`{"url":"h:2","messages":["x"]}`)); err != nil || p.Target != "h:2" || len(p.Messages) != 1 {
		t.Fatalf("plain url: %+v %v", p, err)
	}
	if p, err := decodePayload([]byte(`{"target":"h:3"}`)); err != nil || p.Target != "h:3" {
		t.Fatalf("bare: %+v %v", p, err)
	}
	if _, err := decodePayload([]byte(`{"url":"{bad"}`)); err == nil {
		t.Fatal("bad url JSON accepted")
	}
}
