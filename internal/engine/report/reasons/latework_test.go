package reasons

import (
	"strings"
	"testing"
)

func TestLateWorkWarning(t *testing.T) {
	if r := lateWorkWarning(map[string]uint64{"ops.failed.timeout": 10}); r != nil {
		t.Fatalf("warning without late completions: %+v", r)
	}
	rs := Compute(Input{Counters: map[string]uint64{
		"ops.failed.timeout": 55965, "ops.completed_after_timeout": 11615, "ops.completed_after_timeout.kafka": 11615,
		"ops.timeout_unanswered": 5328, "kafka.throttle": 120, "kafka.throttle_nano": 61_500_000_000,
	}})
	var got *Reason
	for i := range rs {
		if rs[i].Kind == KindLateWork {
			got = &rs[i]
		}
	}
	if got == nil || got.Severity != Warn || got.Count != 11615 {
		t.Fatalf("reasons %+v", rs)
	}
	for _, want := range []string{"11,615 requests of the 55,965 that timed out completed afterwards", "11,615 Kafka records were acknowledged after the timeout", "throttled the Kafka client 120 times", "61.5 s", "5,328 timed-out requests were still unanswered"} {
		if !strings.Contains(got.Message, want) {
			t.Errorf("message %q lacks %q", got.Message, want)
		}
	}
}
