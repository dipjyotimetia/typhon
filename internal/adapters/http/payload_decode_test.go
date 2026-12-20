package httpadapter

import (
	"errors"
	"testing"
)

// A bare URL is not parsed as JSON; an object, null and malformed objects
// still go through json.Unmarshal as before.
func TestDecodePayload(t *testing.T) {
	var p requestPayload
	for _, raw := range []string{"http://x/a", "  https://x", "", "   ", `"http://x"`} {
		if err := decodePayload([]byte(raw), &p); !errors.Is(err, errNotJSONObject) {
			t.Errorf("%q: err = %v, want errNotJSONObject", raw, err)
		}
	}
	p = requestPayload{}
	if err := decodePayload([]byte(" \n{\"url\":\"http://x/b\",\"method\":\"PUT\"}"), &p); err != nil || p.URL != "http://x/b" || p.Method != "PUT" {
		t.Errorf("object: %+v, %v", p, err)
	}
	if err := decodePayload([]byte("null"), &p); err != nil {
		t.Errorf("null: %v", err)
	}
	if err := decodePayload([]byte("{bad"), &p); err == nil || errors.Is(err, errNotJSONObject) {
		t.Errorf("malformed object: err = %v, want a JSON syntax error", err)
	}
}

func BenchmarkDecodePayloadBareURL(b *testing.B) {
	raw := []byte("http://127.0.0.1:8080/api/items?id=1")
	b.ReportAllocs()
	for b.Loop() {
		var p requestPayload
		_ = decodePayload(raw, &p)
	}
}
