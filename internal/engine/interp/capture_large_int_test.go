package interp

import (
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

// A JSON pointer capture of a large integer id (common for snowflake /
// database ids) returns the digits as sent, not a float64-rounded value,
// both for a number captured directly and inside a captured object.
func TestJSONPointerCaptureLargeInteger(t *testing.T) {
	raw := []byte(`{"status":200,"headers":{},"body":"{\"id\":1234567890123456789,\"n\":9007199254740993}"}`)
	for ptr, want := range map[string]string{"/id": "1234567890123456789", "/body/n": "9007199254740993"} {
		got, ok := applyCapture(&planv1.Capture{Source: planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER, Rule: ptr}, raw)
		if !ok || got != want {
			t.Errorf("capture %s = %q (ok=%v), want %q", ptr, got, ok, want)
		}
	}
	// An object capture re-marshals with the numbers' original text.
	got, _ := applyCapture(&planv1.Capture{Source: planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER, Rule: "/body"}, []byte(`{"body":{"user":{"id":1234567890123456789}}}`))
	if got != `{"user":{"id":1234567890123456789}}` {
		t.Errorf("object capture = %q", got)
	}
}

// Trailing data after the JSON document is still refused, as it was with
// json.Unmarshal.
func TestJSONPointerRejectsTrailingData(t *testing.T) {
	if got, ok := jsonPointer([]byte(`{"a":1} {"a":2}`), "/a"); ok {
		t.Fatalf("jsonPointer over two documents = %q, want refused", got)
	}
	if got, ok := jsonPointer([]byte(`{"a":1.50} `), "/a"); !ok || got != "1.50" {
		t.Fatalf("jsonPointer = %q (ok=%v), want 1.50", got, ok)
	}
}
