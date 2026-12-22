package mockserver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func expectedRow(ep EndpointSnapshot, clientErrs int64, expected ...string) Row {
	off := false
	sum := ClientSummary{Metrics: map[string]clientMetric{"s.a.latency_nano": {Count: ep.Count, Errors: clientErrs}}}
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPCart: ep}}
	return Compare(sum, snap, []Mapping{{Endpoint: EPCart, Steps: []string{"s.a"}, Latency: &off, Expected: expected}}, DefaultTolerance)[0]
}

// A key listed twice is left out once: the 30 503s the client did not
// report still differ.
func TestExpectedDeduplicated(t *testing.T) {
	ep := EndpointSnapshot{Count: 100, Errors: 60, ErrorsByKind: map[string]int64{"status_401": 30, "status_503": 30}}
	if r := expectedRow(ep, 0, "status_401", "status_401"); r.OK() {
		t.Error("[status_401, status_401] hid 30 503s")
	}
	r := expectedRow(ep, 30, "status_401", "status_401")
	if !r.OK() || !strings.Contains(r.Note, "30 expected errors left out (status_401: 30)") {
		t.Errorf("note %q, problems %v", r.Note, r.Problems)
	}
}

// Only a 4xx status can be expected: the others are failures the run must
// report.
func TestExpectedOnlyClientErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "map.yaml")
	load := func(key string) error {
		if err := os.WriteFile(path, []byte("- {endpoint: http.cart, steps: [s.a], expected: ["+key+"]}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := LoadMappings(path)
		return err
	}
	for _, k := range []string{"status_503", "reset", "rejected", "status_4", "status_4xx", "status_4010", "status_200", "code_NOT_FOUND"} {
		if err := load(k); err == nil || !strings.Contains(err.Error(), "status_4") {
			t.Errorf("%s: %v", k, err)
		}
		ep := EndpointSnapshot{Count: 10, Errors: 3, ErrorsByKind: map[string]int64{k: 3}}
		if expectedRow(ep, 0, k).OK() {
			t.Errorf("Compare left %s out", k)
		}
	}
	for _, k := range []string{"status_401", "status_404"} {
		if err := load(k); err != nil {
			t.Errorf("%s: %v", k, err)
		}
	}
}

// status_401 excuses expired tokens, not a plan that sends no token or a
// broken one: with every call refused as token_invalid, verify fails.
func TestExpected401IsNotTokenInvalid(t *testing.T) {
	cart := map[string]any{"sku": "SKU-1"}
	for name, auth := range map[string]*Auth{"auth": {TokenTTL: Duration(30 * time.Millisecond)}, "no auth section": nil} {
		s := start(t, Config{Auth: auth, Endpoints: map[string]Endpoint{EPLogin: {Latency: fixedMS(0)}, EPCart: {Latency: fixedMS(0)}}})
		base := "http://" + s.HTTPAddr
		for _, tok := range []string{"", "${token}", "${token}"} {
			if st, _, _ := postJSON(t, base+"/api/cart", tok, cart); st != 401 {
				t.Fatalf("%s: %d", name, st)
			}
		}
		if r := expectedRow(s.Snapshot().Endpoints[EPCart], 0, "status_401"); r.OK() || !strings.Contains(r.Note, "3 of the status_401") {
			t.Errorf("%s: three invalid tokens verified: %q %v", name, r.Note, r.Problems)
		}
		// A run that reported them agrees with the server.
		if r := expectedRow(s.Snapshot().Endpoints[EPCart], 3, "status_401"); !r.OK() {
			t.Errorf("%s: reported invalid tokens: %v", name, r.Problems)
		}
		s.Reset()
		if auth == nil {
			continue
		}
		_, login, _ := postJSON(t, base+"/api/login", "", map[string]string{"user": "u"})
		time.Sleep(40 * time.Millisecond)
		if st, body, _ := postJSON(t, base+"/api/cart", login["token"].(string), cart); st != 401 || body["error"] != "token_expired" {
			t.Fatalf("%d %v", st, body)
		}
		if r := expectedRow(s.Snapshot().Endpoints[EPCart], 0, "status_401"); !r.OK() {
			t.Errorf("an expired token: %v", r.Problems)
		}
	}
}
