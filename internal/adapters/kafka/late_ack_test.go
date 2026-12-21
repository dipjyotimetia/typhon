package kafka

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// slowProduceCluster is a fake broker that holds the first produce request
// until release is closed, as a broker quota does: once a record is in a
// request, franz-go can no longer fail it on cancel, and it is written.
func slowProduceCluster(t *testing.T) (*kfake.Cluster, chan struct{}, chan struct{}) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	arrived, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	cluster.ControlKey(kmsg.Produce.Int16(), func(kmsg.Request) (kmsg.Response, error, bool) {
		if once.CompareAndSwap(false, true) {
			close(arrived)
			cluster.SleepControl(func() { <-release })
		}
		return nil, nil, false
	})
	return cluster, arrived, release
}

func franzHandler(t *testing.T, cluster *kfake.Cluster, opts ...Option) *handler {
	t.Helper()
	h := newHandler(nil, opts...)
	_, err := h.Prepare(context.Background(), &adapterv1.PrepareRequest{Config: map[string]string{
		"broker": "franz", "brokers": strings.Join(cluster.ListenAddrs(), ","),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = h.Shutdown(context.Background(), &adapterv1.ShutdownRequest{}) })
	return h
}

func produceOp(deadline time.Time) *adapterv1.Operation {
	body, _ := json.Marshal(map[string]string{"topic": "orders", "value": "v"})
	return &adapterv1.Operation{OpId: 1, Kind: "produce", Payload: body, DeadlineUnixNano: deadline.UnixNano()}
}

// The host gave up on the op (cancelled its context) while the record was
// in a produce request the broker held. The record is written when the
// broker answers, so the adapter answers OK with where it was written: the
// host reports that as an op completed after its timeout instead of
// dropping it.
func TestProduceAckedAfterCancelIsOK(t *testing.T) {
	cluster, arrived, release := slowProduceCluster(t)
	h := franzHandler(t, cluster)
	ctx, cancel := context.WithCancel(context.Background())
	type res struct {
		out *adapterv1.Outcome
		err error
	}
	done := make(chan res, 1)
	go func() {
		out, err := h.Execute(ctx, produceOp(time.Now().Add(100*time.Millisecond)))
		done <- res{out, err}
	}()
	<-arrived
	cancel() // what the host's Cancel frame does
	time.Sleep(150 * time.Millisecond)
	close(release)
	var r res
	select {
	case r = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("produce never returned")
	}
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("status %v (%s), want OK: the record was written", r.out.GetStatus(), r.out.GetErrorMessage())
	}
	if !strings.Contains(string(r.out.GetCapturesJson()), `"offset":0`) {
		t.Fatalf("captures %s, want the written offset", r.out.GetCapturesJson())
	}
}

// Past the deadline with the host still waiting, an acknowledged record is
// a timeout that says the record was written.
func TestProduceAckedAfterDeadlineIsTimeoutWritten(t *testing.T) {
	cluster, arrived, release := slowProduceCluster(t)
	// The run counts it as completed after its timeout, through the hook,
	// so ops.ok plus that count reconcile with the records written.
	var heard []uint64
	h := franzHandler(t, cluster, WithWrittenAfterDeadlineHook(func(id uint64) { heard = append(heard, id) }))
	done := make(chan *adapterv1.Outcome, 1)
	go func() {
		out, _ := h.Execute(context.Background(), produceOp(time.Now().Add(50*time.Millisecond)))
		done <- out
	}()
	<-arrived
	time.Sleep(100 * time.Millisecond)
	close(release)
	out := <-done
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT || !strings.Contains(out.GetErrorMessage(), "written") {
		t.Fatalf("status %v %q, want TIMEOUT saying the record was written", out.GetStatus(), out.GetErrorMessage())
	}
	if len(heard) != 1 || heard[0] != 1 {
		t.Fatalf("written-after-deadline hook heard %v, want op 1 once", heard)
	}
}

// A broker throttle (quota) reaches the throttle hook.
func TestThrottleHookHearsBrokerThrottle(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	cluster.ControlKey(kmsg.Produce.Int16(), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.ProduceRequest)
		resp := req.ResponseKind().(*kmsg.ProduceResponse)
		resp.ThrottleMillis = 20
		for _, rt := range req.Topics {
			st := kmsg.NewProduceResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				sp := kmsg.NewProduceResponseTopicPartition()
				sp.Partition = rp.Partition
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	var total atomic.Int64
	s := New(nil, WithThrottleHook(func(d time.Duration) { total.Add(int64(d)) }))
	_, err = s.Prepare(context.Background(), &adapterv1.PrepareRequest{Config: map[string]string{
		"broker": "franz", "brokers": strings.Join(cluster.ListenAddrs(), ","),
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = s.Shutdown(context.Background(), &adapterv1.ShutdownRequest{}) }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := s.h.Execute(ctx, produceOp(time.Now().Add(20*time.Second)))
	if err != nil || out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("produce: %v %v %s", err, out.GetStatus(), out.GetErrorMessage())
	}
	if got := time.Duration(total.Load()); got != 20*time.Millisecond {
		t.Fatalf("throttle hook heard %v, want 20ms", got)
	}
}
