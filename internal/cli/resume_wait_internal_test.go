package cli

import (
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/controller"
)

// R3: a resumed --auto controller waits for uploads until its reconnect
// window ends, even when it came back after the deadline and the finish
// grace; a run it did not resume waits for the finish grace as before.
func TestUploadWaitCoversReconnectWindow(t *testing.T) {
	now := time.Now()
	deadline := now.Add(-5 * time.Minute)
	if got := uploadWaitUntil(controller.Progress{Deadline: deadline}, 2*time.Minute); !got.Equal(deadline.Add(2 * time.Minute)) {
		t.Fatalf("wait until %s", got)
	}
	reconnect := now.Add(15 * time.Second)
	if got := uploadWaitUntil(controller.Progress{Deadline: deadline, ReconnectBy: reconnect}, 2*time.Minute); !got.Equal(reconnect) {
		t.Fatalf("resumed: wait until %s, want %s", got, reconnect)
	}
}
