package kafka

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/twmb/franz-go/pkg/kfake"
)

func TestParseClientOptions(t *testing.T) {
	co, err := parseClientOptions(map[string]string{})
	if err != nil || co.acks != acksAll || len(co.producer) != 0 || len(co.consumer) != 0 {
		t.Fatalf("defaults: %+v %v", co, err)
	}
	co, err = parseClientOptions(map[string]string{
		"compression": "lz4", "linger": "0s", "batch_max_bytes": "65536", "max_buffered_records": "100",
		"acks": "none", "start_offset": "latest",
	})
	if err != nil {
		t.Fatal(err)
	}
	// lz4, linger, batch, buffer, acks, and idempotency off for acks none.
	if co.acks != acksNone || len(co.producer) != 6 || len(co.consumer) != 1 {
		t.Fatalf("%+v", co)
	}
	for _, bad := range []map[string]string{
		{"compression": "brotli"}, {"linger": "-1ms"}, {"linger": "soon"}, {"batch_max_bytes": "0"},
		{"batch_max_bytes": "3000000000"}, {"max_buffered_records": "0"}, {"acks": "2"},
		{"acks": "leader", "idempotent": "true"}, {"idempotent": "maybe"}, {"start_offset": "newest"},
	} {
		if _, err := parseClientOptions(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

// Options reach the clients: zstd, acks from the leader without the
// idempotent producer, and a new group that starts at the latest offset so
// it does not read what was there before.
func TestFranzOptionsApply(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	brokers := strings.Join(cluster.ListenAddrs(), ",")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// An old record, before the group exists.
	old := franzHandler(t, cluster)
	if out, _ := old.Execute(ctx, produceOp(time.Now().Add(10*time.Second))); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("seed produce: %v %s", out.GetStatus(), out.GetErrorMessage())
	}

	h := newHandler(nil)
	if _, err := h.Prepare(ctx, &adapterv1.PrepareRequest{Config: map[string]string{
		"broker": "franz", "brokers": brokers, "compression": "zstd", "acks": "leader", "linger": "1ms", "start_offset": "latest",
	}}); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = h.Shutdown(context.Background(), &adapterv1.ShutdownRequest{}) }()

	// A payload's acks must match the producer's.
	body, _ := json.Marshal(map[string]string{"topic": "orders", "value": "x", "acks": "all"})
	if out, _ := h.Execute(ctx, &adapterv1.Operation{OpId: 1, Kind: "produce", Payload: body}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		!strings.Contains(out.GetErrorMessage(), "leader") {
		t.Fatalf("acks all with producer acks leader: %v %s", out.GetStatus(), out.GetErrorMessage())
	}

	// Join the group first (latest = after the old record), then produce.
	h.mu.Lock()
	b := h.broker
	h.mu.Unlock()
	cctx, ccancel := context.WithCancel(ctx)
	defer ccancel()
	ch, err := b.Consume(cctx, "orders", "fresh")
	if err != nil {
		t.Fatal(err)
	}
	// The group must have its partition and its start offset before the
	// new record, or latest would skip the new record too.
	time.Sleep(2 * time.Second)
	body, _ = json.Marshal(map[string]string{"topic": "orders", "value": "new", "acks": "leader"})
	if out, _ := h.Execute(ctx, &adapterv1.Operation{OpId: 2, Kind: "produce", Payload: body}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("produce: %v %s", out.GetStatus(), out.GetErrorMessage())
	}
	select {
	case r := <-ch:
		if string(r.Value) != "new" {
			t.Fatalf("a new group with startOffset latest read %q, want only the new record", r.Value)
		}
	case <-ctx.Done():
		t.Fatal("no record")
	}
}

func TestPrepareRefusesBadOptions(t *testing.T) {
	h := newHandler(nil)
	_, err := h.Prepare(context.Background(), &adapterv1.PrepareRequest{Config: map[string]string{"broker": "memory", "acks": "some"}})
	if err == nil || !strings.Contains(err.Error(), "acks") {
		t.Fatalf("err %v", err)
	}
}
