package phases

import (
	"reflect"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

func hist(vals ...int64) *hdr.Histogram {
	h := iev.NewLatencyHistogram()
	for _, v := range vals {
		_ = h.RecordValue(v)
	}
	return h
}

func TestParseKey(t *testing.T) {
	names := Names{Steps: [][2]string{{"api", "GET /v1.2/users"}}, Scenarios: []string{"web.v2", "web"}}
	tests := []struct {
		key                   string
		phase, scenario, step string
		ok                    bool
	}{
		{"phase_nano:dns", "dns", "", "", true},
		{"phase_nano:waiting:shop.pay", "waiting", "shop", "pay", true},                       // the engine's form
		{"phase_nano:waiting:shop/pay", "waiting", "shop", "pay", true},                       // the contract's first spelling
		{"phase_nano:waiting:api.GET /v1.2/users", "waiting", "api", "GET /v1.2/users", true}, // a known step
		{"phase_nano:tls:web.v2.login", "tls", "web.v2", "login", true},                       // longest known scenario
		{"phase_nano:tls:web.home", "tls", "web", "home", true},
		{"phase_nano:tls:a.b.c", "tls", "a", "b.c", true}, // unknown: first '.'
		{"phase_nano:", "", "", "", false},
		{"phase_nano::shop.pay", "", "", "", false},
		{"phase_nano:dns:shop", "", "", "", false},
		{"phase_nano:dns:.pay", "", "", "", false},
		{"phase_nano:dns@5s..", "", "", "", false},
		{"shop.pay.latency_nano", "", "", "", false},
		{"journey_nano:shop", "", "", "", false},
	}
	for _, tt := range tests {
		p, sc, st, ok := ParseKey(tt.key, names)
		if p != tt.phase || sc != tt.scenario || st != tt.step || ok != tt.ok {
			t.Errorf("ParseKey(%q) = %q %q %q %v", tt.key, p, sc, st, ok)
		}
	}
	if Key("dns", "", "") != "phase_nano:dns" || Key("dns", "shop", "pay") != "phase_nano:dns:shop.pay" {
		t.Error("Key")
	}
}

func TestSortCanonicalThenExtras(t *testing.T) {
	names := []string{"zeta", "receiving", "tls", "alpha", "blocked", "waiting", "dns", "sending", "connect"}
	Sort(names)
	want := []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving", "alpha", "zeta"}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("got %v, want %v", names, want)
	}
}

// Values in the histogram's lowest (1us) bucket are 0: a reused
// connection's connect phase is recorded as 0 or 1us and must not show as
// "0.001 ms".
func TestFloor(t *testing.T) {
	st, ok := Of("connect", hist(0, 0, 500, 1000, 1023))
	if !ok || st.Count != 5 || st.Avg != 0 || st.Min != 0 || st.Med != 0 || st.P99 != 0 || st.Max != 0 {
		t.Errorf("all within the floor: %+v", st)
	}
	st, _ = Of("connect", hist(0, 0, 0, 2_000_000))
	if st.Med != 0 || st.Max < 1_990_000 || st.Avg < 490_000 || st.Avg > 510_000 {
		t.Errorf("mixed: %+v (a mean over zeros is a real mean)", st)
	}
	if _, ok := Of("x", nil); ok {
		t.Error("nil histogram")
	}
	if _, ok := Of("x", hist()); ok {
		t.Error("empty histogram")
	}
}

func TestCollect(t *testing.T) {
	hists := map[string]*hdr.Histogram{
		"phase_nano:waiting":                 hist(10e6, 20e6),
		"phase_nano:connect":                 hist(0, 3e6),
		"phase_nano:quic_handshake":          hist(1e6),
		"phase_nano:waiting:shop.pay":        hist(20e6),
		"phase_nano:connect:shop.pay":        hist(3e6),
		"phase_nano:waiting:browse.home":     hist(10e6),
		"phase_nano:connect:browse/home":     hist(0), // the other spelling, same step
		"phase_nano:quic_handshake:zz.extra": hist(1e6),
		"phase_nano:blocked:browse.home":     hist(), // empty: ignored
		"shop.pay.latency_nano":              hist(30e6),
	}
	b := Collect(hists, Names{Steps: [][2]string{{"browse", "home"}, {"shop", "pay"}}})
	if want := []string{"connect", "waiting", "quic_handshake"}; !reflect.DeepEqual(b.Names, want) {
		t.Fatalf("names %v, want %v", b.Names, want)
	}
	if len(b.Run) != 3 || b.Run[0].Phase != "connect" || b.Run[1].Phase != "waiting" || b.Run[1].Count != 2 {
		t.Fatalf("run %+v", b.Run)
	}
	var labels []string
	for _, s := range b.Steps {
		labels = append(labels, s.Label())
	}
	if want := []string{"browse / home", "shop / pay", "zz / extra"}; !reflect.DeepEqual(labels, want) {
		t.Fatalf("steps %v, want plan order then by name", labels)
	}
	if c, ok := b.Steps[0].Get("connect"); !ok || c.Max != 0 {
		t.Errorf("browse/home connect %+v", c)
	}
	if tot := b.Steps[1].Total(); tot < 22.9e6 || tot > 23.1e6 {
		t.Errorf("shop/pay total %v, want about 23ms", tot)
	}
	if b.Empty() || !(Collect(map[string]*hdr.Histogram{"a.b.latency_nano": hist(1)}, Names{})).Empty() {
		t.Error("Empty")
	}
}

// Without run-wide keys (partial evidence), run-wide phases merge the
// steps' histograms.
func TestCollectMergesStepsWhenRunWideMissing(t *testing.T) {
	b := Collect(map[string]*hdr.Histogram{
		"phase_nano:waiting:a.x": hist(10e6),
		"phase_nano:waiting:b.y": hist(30e6),
	}, Names{})
	if len(b.Run) != 1 || b.Run[0].Count != 2 || b.Run[0].Avg < 19.9e6 || b.Run[0].Avg > 20.1e6 {
		t.Errorf("run %+v", b.Run)
	}
}

// A phase that happened in only some requests (a new connection's connect)
// keeps statistics over those requests, knows how many of the step's
// requests that was, and adds its share, not its mean, to the step total.
func TestPartialPhase(t *testing.T) {
	b := Collect(map[string]*hdr.Histogram{
		"phase_nano:waiting":       hist(4e6, 4e6, 4e6, 4e6),
		"phase_nano:connect":       hist(2e6),
		"phase_nano:waiting:s.get": hist(4e6, 4e6, 4e6, 4e6),
		"phase_nano:connect:s.get": hist(2e6),
	}, Names{Scenarios: []string{"s"}})
	for _, stats := range [][]Stat{b.Run, b.Steps[0].Phases} {
		c, ok := Get(stats, "connect")
		if !ok || c.Count != 1 || c.Requests != 4 || !c.Partial() {
			t.Fatalf("connect %+v", c)
		}
		if c.Med < 1.9e6 || c.Avg < 1.9e6 {
			t.Errorf("connect statistics are over the requests it happened in: %+v", c)
		}
		if got := c.PerRequest(); got < 0.49e6 || got > 0.51e6 {
			t.Errorf("connect per request = %v, want about 0.5 ms", got)
		}
		if w, _ := Get(stats, "waiting"); w.Partial() || w.PerRequest() != w.Avg {
			t.Errorf("waiting %+v", w)
		}
		if tot := Total(stats); tot < 4.4e6 || tot > 4.6e6 {
			t.Errorf("total = %v, want about 4.5 ms", tot)
		}
	}
}

// Regression: retry_after (the wait a 429 asked for) and rtt (a round trip
// overlapping the op) were added to the step's total as if the request had
// spent that time. They keep their statistics and add nothing.
func TestNonAdditivePhasesStayOutOfTotal(t *testing.T) {
	b := Collect(map[string]*hdr.Histogram{
		"phase_nano:waiting:s.get":     hist(4e6, 4e6),
		"phase_nano:retry_after:s.get": hist(30e9, 30e9),
		"phase_nano:rtt:s.get":         hist(9e6, 9e6),
	}, Names{Scenarios: []string{"s"}})
	st := b.Steps[0]
	if tot := st.Total(); tot < 3.9e6 || tot > 4.1e6 {
		t.Fatalf("total %v, want the waiting phase's 4 ms alone", tot)
	}
	for _, n := range []string{"retry_after", "rtt"} {
		s, ok := st.Get(n)
		if !ok || s.Avg < 1e6 || s.PerRequest() != 0 || Additive(n) {
			t.Fatalf("%s: %+v (additive %v)", n, s, Additive(n))
		}
	}
	if !Additive("waiting") || !Additive("receiving") {
		t.Fatal("canonical phases are additive")
	}
}
