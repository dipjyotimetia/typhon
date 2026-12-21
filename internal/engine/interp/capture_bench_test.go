package interp

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

// captureEnvelope is an HTTP adapter capture of a product listing of about
// size bytes, with a "next" link at the end, as in campaign R1/P5.
func captureEnvelope(size int) []byte {
	var b strings.Builder
	b.WriteString(`{"items":[`)
	for i := 0; b.Len() < size-200; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"id":"p-%05d","sku":"SKU-%05d","name":"Product \"%d\" \u00e9","price":%d.99,"tags":["a","b"],"stock":{"n":%d,"warehouse":"w1"}}`, i, i, i, i, i)
	}
	b.WriteString(`],"page":2,"next":"/api/products?page=3"}`)
	env, _ := json.Marshal(map[string]any{
		"status":  200,
		"headers": map[string]string{"Content-Type": "application/json", "X-Request-Id": "abc"},
		"body":    b.String(),
	})
	return env
}

func BenchmarkCapturePointer(b *testing.B) {
	for _, size := range []int{3 << 10, 21 << 10, 41 << 10} {
		raw := captureEnvelope(size)
		c := &planv1.Capture{Source: planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER, Rule: "/next"}
		b.Run(fmt.Sprintf("body=%dKB/scan", size>>10), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if v, ok := applyCapture(c, raw); !ok || v != "/api/products?page=3" {
					b.Fatalf("%q %v", v, ok)
				}
			}
		})
		// The decoder the scanner replaced (jsonscan_test.go), for A/B.
		b.Run(fmt.Sprintf("body=%dKB/decoder", size>>10), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if v, ok := refCapturePointer(raw, c.Rule); !ok || v != "/api/products?page=3" {
					b.Fatalf("%q %v", v, ok)
				}
			}
		})
	}
}
