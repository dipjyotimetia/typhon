package mockserver

import (
	"context"
	"encoding/json"
	"errors"
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream/rawstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func fixedMS(n int) Latency {
	return Latency{Kind: "fixed", Fixed: Duration(time.Duration(n) * time.Millisecond)}
}

// start builds and starts a server on loopback ports.
func start(t *testing.T, cfg Config) *Server {
	t.Helper()
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	if cfg.Listen == (Listen{}) {
		cfg.Listen = Listen{HTTP: "127.0.0.1:0", GRPC: "127.0.0.1:0", PubSub: "127.0.0.1:0", Temporal: "127.0.0.1:0"}
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// A seeded schedule repeats; windows never overlap and keep their spacing.
func TestScheduleSeededAndOrdered(t *testing.T) {
	l := Latency{Kind: "lognormal", Median: Duration(40 * time.Millisecond), P99: Duration(250 * time.Millisecond)}
	mk := func() *schedule {
		return (&schedule{kind: "pause", every: time.Second, jitter: 300 * time.Millisecond, length: l, factor: 1, rng: rand.New(rand.NewPCG(streamSeed(5, "#pause")))}).start()
	}
	a, b := mk(), mk()
	ea, eb := a.events(time.Minute), b.events(time.Minute)
	if len(ea) < 50 || len(ea) != len(eb) {
		t.Fatalf("events %d and %d", len(ea), len(eb))
	}
	for i := range ea {
		if ea[i] != eb[i] {
			t.Fatalf("window %d differs: %+v vs %+v", i, ea[i], eb[i])
		}
		if i > 0 && ea[i].StartMS < ea[i-1].EndMS {
			t.Fatalf("windows overlap: %+v %+v", ea[i-1], ea[i])
		}
		if ea[i].EndMS <= ea[i].StartMS {
			t.Fatalf("empty window %+v", ea[i])
		}
	}
	// at agrees with the listed windows.
	c := mk()
	w := ea[3]
	mid := time.Duration((w.StartMS + w.EndMS) / 2 * 1e6)
	if got, in := c.at(mid); !in || ms(int64(got.start)) != w.StartMS {
		t.Fatalf("at(%v) = %+v %v, want inside %+v", mid, got, in, w)
	}
	if _, in := c.at(time.Duration(w.EndMS*1e6) + time.Microsecond); in {
		t.Fatal("inside a window after it ended")
	}
}

// M1: with a 5 ms service and a 100 ms pause every 400 ms, some requests
// stall and the longest total is the pause plus about one service time.
func TestPausesStallRequests(t *testing.T) {
	s := start(t, Config{
		Endpoints: map[string]Endpoint{EPProduct: {Latency: fixedMS(5)}},
		Pauses:    &Pauses{Every: Duration(400 * time.Millisecond), Duration: fixedMS(100)},
	})
	url := "http://" + s.HTTPAddr + "/api/products/3"
	deadline := time.Now().Add(1300 * time.Millisecond)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for time.Now().Before(deadline) {
				res, err := http.Get(url)
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, res.Body)
				_ = res.Body.Close()
			}
		})
	}
	wg.Wait()
	snap := s.Snapshot()
	e := snap.Endpoints[EPProduct]
	if e.Stalled == nil || e.Stalled.Count == 0 {
		t.Fatalf("no request stalled: %+v", e)
	}
	if e.Total.MaxMS < 100 || e.Total.MaxMS > 115 {
		t.Errorf("total max %.1f ms, want 100-115 (a pause plus a service time)", e.Total.MaxMS)
	}
	if e.MaxMS < 100 {
		t.Errorf("service max %.1f ms leaves the stall out", e.MaxMS)
	}
	if e.Stalled.MaxMS > 100.5 {
		t.Errorf("stall max %.1f ms, longer than the pause", e.Stalled.MaxMS)
	}
	var pauses int
	for _, ev := range snap.Events {
		if ev.Kind == "pause" {
			pauses++
			if d := ev.EndMS - ev.StartMS; d < 99.9 || d > 100.1 {
				t.Errorf("pause %+v is not 100 ms", ev)
			}
		}
	}
	if pauses < 3 || pauses > 4 {
		t.Errorf("%d pauses in 1.3 s, want 3 (every 400 ms)", pauses)
	}
	// Reset restarts the clock: no pause has begun yet.
	s.Reset()
	if ev := s.Snapshot().Events; len(ev) != 0 {
		t.Errorf("events after reset: %+v", ev)
	}
}

// M3: the service time starts at factor x and falls to 1x.
func TestWarmup(t *testing.T) {
	tl := &timeline{warmup: &Warmup{Duration: Duration(10 * time.Second), Factor: 3}}
	for _, tc := range []struct {
		el   time.Duration
		want time.Duration
	}{{0, 30 * time.Millisecond}, {5 * time.Second, 20 * time.Millisecond}, {10 * time.Second, 10 * time.Millisecond}, {time.Minute, 10 * time.Millisecond}} {
		if got := tl.warm(10*time.Millisecond, tc.el); got != tc.want {
			t.Errorf("warm at %v = %v, want %v", tc.el, got, tc.want)
		}
	}
	s := start(t, Config{
		Endpoints: map[string]Endpoint{EPProduct: {Latency: fixedMS(10)}},
		Warmup:    &Warmup{Duration: Duration(time.Hour), Factor: 4},
	})
	res, err := http.Get("http://" + s.HTTPAddr + "/api/products/3")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if e := s.Snapshot().Endpoints[EPProduct]; e.MaxMS < 38 || e.MaxMS > 45 {
		t.Errorf("first request served in %.1f ms, want about 40 (10 ms x 4)", e.MaxMS)
	}
}

// M2: the mix draws each kind at its rate from its own stream, and leaves
// the latency stream as it was.
func TestErrorMixRatesAndStreams(t *testing.T) {
	l := Latency{Kind: "lognormal", Median: Duration(5 * time.Millisecond), P99: Duration(30 * time.Millisecond)}
	plain := Config{Seed: 3, Endpoints: map[string]Endpoint{EPCheckout: {Latency: l}}}
	mixed := Config{Seed: 3, Endpoints: map[string]Endpoint{EPCheckout: {Latency: l, Errors: []ErrorSpec{
		{Rate: 0.1, Kind: "status", Status: 503},
		{Rate: 0.05, Kind: "status", Status: 429, RetryAfter: Duration(1500 * time.Millisecond)},
		{Rate: 0.02, Kind: "reset"},
	}}}}
	if err := mixed.Validate(); err != nil {
		t.Fatal(err)
	}
	a, b := newBehaviour(plain), newBehaviour(mixed)
	counts := map[string]int{}
	const n = 200_000
	for range n {
		da, _ := a.draw(EPCheckout)
		db, f := b.drawFailure(EPCheckout, 1)
		if da != db {
			t.Fatal("an errors list changed the latency sequence")
		}
		if f != nil {
			counts[f.key]++
		}
	}
	for key, want := range map[string]float64{"status_503": 0.1, "status_429": 0.05, "reset": 0.02} {
		if got := float64(counts[key]) / n; got < want*0.9 || got > want*1.1 {
			t.Errorf("%s drawn %.4f, want %.3f", key, got, want)
		}
	}
	if f := b.mixes[EPCheckout].list[1]; f.retryAfter != "2" {
		t.Errorf("retryAfter 1.5s = %q, want 2 (whole seconds, rounded up)", f.retryAfter)
	}
	// A burst multiplies every rate.
	c := newBehaviour(mixed)
	var burst int
	for range 10_000 {
		if _, f := c.drawFailure(EPCheckout, 5); f != nil {
			burst++
		}
	}
	if got := float64(burst) / 10_000; got < 0.80 || got > 0.90 {
		t.Errorf("x5 burst failed %.3f of requests, want 0.85", got)
	}
}

func TestErrorMixValidation(t *testing.T) {
	bad := map[string]Endpoint{
		EPCheckout:   {Errors: []ErrorSpec{{Rate: 0.7, Kind: "status"}, {Rate: 0.4, Kind: "reset"}}},
		EPLogin:      {Errors: []ErrorSpec{{Rate: 0.1, Kind: "close", Code: "1013"}}},
		EPGRPCEcho:   {Errors: []ErrorSpec{{Rate: 0.1, Kind: "status", Code: "NOT_FOUND"}}},
		EPGRPCTalk:   {Errors: []ErrorSpec{{Rate: 0.1, Kind: "truncate"}}},
		EPWSMessage:  {Errors: []ErrorSpec{{Rate: 0.1, Kind: "close", Code: "1000"}}},
		EPProduct:    {ErrorRate: 0.1, Errors: []ErrorSpec{{Rate: 0.1, Kind: "status"}}},
		EPCart:       {Errors: []ErrorSpec{{Rate: 0.1, Kind: "hang", After: Duration(time.Second)}}},
		EPProducts:   {Burst: &Burst{Every: Duration(time.Second), Duration: Duration(time.Second), Factor: 0.5}},
		EPWSPush:     {Capacity: &Capacity{Workers: 1}},
		EPPubSubPull: {Errors: []ErrorSpec{{Rate: 0.1, Kind: "reset"}}},
	}
	for name, e := range bad {
		if err := (Config{Endpoints: map[string]Endpoint{name: e}}).Validate(); err == nil {
			t.Errorf("%s accepted %+v", name, e)
		}
	}
	for _, c := range []Config{
		{Pauses: &Pauses{Every: 0, Duration: fixedMS(1)}},
		{Pauses: &Pauses{Every: Duration(time.Second), Jitter: Duration(time.Second), Duration: fixedMS(1)}},
		{Warmup: &Warmup{Duration: Duration(time.Second), Factor: 0.5}},
		{Payload: &Payload{DescriptionMedian: 100, DescriptionP99: 50}},
		{HTTP: &HTTPConn{MaxConns: -1}},
		{WS: &WSConn{Push: &WSPush{Every: fixedMS(1000), Size: 4}}},
	} {
		if c.Validate() == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}

// M2 over HTTP: each kind reaches the client as it should, and the truth
// counts it by kind.
func TestHTTPErrorKinds(t *testing.T) {
	one := func(spec ErrorSpec) []ErrorSpec { spec.Rate = 1; return []ErrorSpec{spec} }
	s := start(t, Config{Endpoints: map[string]Endpoint{
		EPLogin:    {Latency: fixedMS(1), Errors: one(ErrorSpec{Kind: "status", Status: 429, RetryAfter: Duration(time.Second)})},
		EPProduct:  {Latency: fixedMS(1), Errors: one(ErrorSpec{Kind: "truncate"})},
		EPCart:     {Latency: fixedMS(1), Errors: one(ErrorSpec{Kind: "reset"})},
		EPCheckout: {Latency: fixedMS(1), Errors: one(ErrorSpec{Kind: "hang", For: Duration(60 * time.Millisecond)})},
		EPProducts: {Latency: fixedMS(1), Errors: one(ErrorSpec{Kind: "status", Status: 504, After: Duration(80 * time.Millisecond)})},
	}})
	base := "http://" + s.HTTPAddr
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	res, err := client.Post(base+"/api/login", "application/json", strings.NewReader(`{"user":"a"}`))
	if err != nil || res.StatusCode != 429 || res.Header.Get("Retry-After") != "1" {
		t.Fatalf("status kind: %v %v", res, err)
	}
	_ = res.Body.Close()
	res, err = client.Get(base + "/api/products/9")
	if err != nil {
		t.Fatalf("truncate: headers should arrive: %v", err)
	}
	if _, err := io.ReadAll(res.Body); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncate: body read %v, want unexpected EOF", err)
	}
	_ = res.Body.Close()
	auth := func(path, body string) error {
		req, _ := http.NewRequest(http.MethodPost, base+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok_a")
		res, err := client.Do(req)
		if err == nil {
			_ = res.Body.Close()
		}
		return err
	}
	if err := auth("/api/cart", `{"sku":"x"}`); err == nil {
		t.Error("reset: the request succeeded")
	}
	t0 := time.Now()
	if err := auth("/api/checkout", `{"cart_id":"c"}`); err == nil {
		t.Error("hang: the request succeeded")
	}
	if el := time.Since(t0); el < 55*time.Millisecond {
		t.Errorf("hang closed after %v, want 60 ms", el)
	}
	t0 = time.Now()
	res, err = client.Get(base + "/api/products")
	if err != nil || res.StatusCode != 504 || time.Since(t0) < 75*time.Millisecond {
		t.Fatalf("slow failure: %v %v after %v", res, err, time.Since(t0))
	}
	_ = res.Body.Close()
	time.Sleep(20 * time.Millisecond) // the server records after the close
	snap := s.Snapshot()
	for ep, key := range map[string]string{EPLogin: "status_429", EPProduct: "truncate", EPCart: "reset", EPCheckout: "hang", EPProducts: "status_504"} {
		e := snap.Endpoints[ep]
		if e.Count != 1 || e.Errors != 1 || e.ErrorsByKind[key] != 1 {
			t.Errorf("%s: count %d errors %d byKind %v, want one %s", ep, e.Count, e.Errors, e.ErrorsByKind, key)
		}
	}
	if e := snap.Endpoints[EPCheckout]; e.MaxMS < 59 {
		t.Errorf("hang service %.1f ms, want the 60 ms held", e.MaxMS)
	}
}

// errorsByKind sums to errors: handler 4xx, rejections and scripted
// errors each have a key.
func TestErrorsByKindSumsToErrors(t *testing.T) {
	s := start(t, Config{Endpoints: map[string]Endpoint{EPCart: {Latency: fixedMS(1)}}})
	if code, _ := post(t, "http://"+s.HTTPAddr+"/api/cart", "", `{}`); code != 401 {
		t.Fatalf("status %d", code)
	}
	e := s.Snapshot().Endpoints[EPCart]
	var sum int64
	for _, v := range e.ErrorsByKind {
		sum += v
	}
	if sum != e.Errors || e.ErrorsByKind["status_401"] != 1 {
		t.Fatalf("errors %d byKind %v", e.Errors, e.ErrorsByKind)
	}
}

// M2 over gRPC: a chosen code; reset on the stream answers the frame, then
// fails it.
func TestGRPCErrorKinds(t *testing.T) {
	s := start(t, Config{Endpoints: map[string]Endpoint{
		EPGRPCEcho: {Latency: fixedMS(1), Errors: []ErrorSpec{{Rate: 1, Kind: "status", Code: "RESOURCE_EXHAUSTED"}}},
		EPGRPCTalk: {Latency: fixedMS(1), Errors: []ErrorSpec{{Rate: 1, Kind: "reset"}}},
	}})
	conn, err := grpc.NewClient(s.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := refserverv1.NewEchoServiceClient(conn).Echo(ctx, &refserverv1.EchoRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("echo: %v", err)
	}
	st, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, TalkMethod, grpc.CallContentSubtype(rawstream.CodecName))
	if err != nil {
		t.Fatal(err)
	}
	frame := []byte("hello")
	if err := st.SendMsg(&frame); err != nil {
		t.Fatal(err)
	}
	var got []byte
	if err := st.RecvMsg(&got); err != nil || string(got) != "hello" {
		t.Fatalf("first frame %q %v, want the echo", got, err)
	}
	if err := st.RecvMsg(&got); status.Code(err) != codes.Unavailable {
		t.Fatalf("after reset %v, want UNAVAILABLE", err)
	}
	snap := s.Snapshot()
	if k := snap.Endpoints[EPGRPCEcho].ErrorsByKind; k["code_RESOURCE_EXHAUSTED"] != 1 {
		t.Errorf("echo byKind %v", k)
	}
	if k := snap.Endpoints[EPGRPCTalk].ErrorsByKind; k["reset"] != 1 {
		t.Errorf("talk byKind %v", k)
	}
}

// M2 over WebSocket: close with a scripted code.
func TestWSCloseKind(t *testing.T) {
	s := start(t, Config{Endpoints: map[string]Endpoint{
		EPWSMessage: {Latency: fixedMS(1), Errors: []ErrorSpec{{Rate: 1, Kind: "close", Code: "1013"}}},
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+s.HTTPAddr+"/ws/chat", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageText, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Read(ctx); websocket.CloseStatus(err) != 1013 {
		t.Fatalf("read %v, want close 1013", err)
	}
	if k := s.Snapshot().Endpoints[EPWSMessage].ErrorsByKind; k["close_1013"] != 1 {
		t.Errorf("byKind %v", k)
	}
}

func getJSON(t *testing.T, url string) (map[string]any, int) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%s: %v", url, err)
	}
	return out, len(raw)
}

// M4: drawn description sizes, repeatable per seed and page; per_page, q
// and the next link.
func TestPayloadAndPagination(t *testing.T) {
	cfg := Config{Seed: 7, Endpoints: map[string]Endpoint{EPProducts: {Latency: fixedMS(0)}}, Payload: &Payload{DescriptionMedian: 180, DescriptionP99: 2500}}
	s := start(t, cfg)
	base := "http://" + s.HTTPAddr + "/api/products"
	var sizes []int
	for p := 1; p <= 25; p++ {
		_, n := getJSON(t, base+"?page="+strconv.Itoa(p))
		sizes = append(sizes, n)
	}
	slices.Sort(sizes)
	if sizes[0] < 3_000 || sizes[len(sizes)-1] > 60_000 || sizes[0] == sizes[len(sizes)-1] {
		t.Errorf("page sizes %v, want 3-40 KB and varied", sizes)
	}
	a, na := getJSON(t, base+"?page=3")
	other := start(t, cfg)
	b, nb := getJSON(t, "http://"+other.HTTPAddr+"/api/products?page=3")
	if na != nb || a["items"].([]any)[0].(map[string]any)["description"] != b["items"].([]any)[0].(map[string]any)["description"] {
		t.Error("the same seed and page gave different bodies")
	}
	if a["next"] != "/api/products?page=4&per_page=20" {
		t.Errorf("next %v", a["next"])
	}
	big, _ := getJSON(t, base+"?per_page=500")
	if len(big["items"].([]any)) != 100 || big["per_page"].(float64) != 100 {
		t.Errorf("per_page 500 gave %d items", len(big["items"].([]any)))
	}
	books, _ := getJSON(t, base+"?q=Book&per_page=50")
	if books["total"].(float64) != 83 || len(books["items"].([]any)) != 50 || books["next"] != "/api/products?page=2&per_page=50&q=book" {
		t.Errorf("q=book: total %v items %d next %v", books["total"], len(books["items"].([]any)), books["next"])
	}
	for _, it := range books["items"].([]any) {
		if it.(map[string]any)["category"] != "books" {
			t.Fatalf("q=book listed %v", it)
		}
	}
	last, _ := getJSON(t, base+"?q=book&per_page=50&page=2")
	if len(last["items"].([]any)) != 33 || last["next"] != nil {
		t.Errorf("last page: %d items, next %v", len(last["items"].([]any)), last["next"])
	}
	// Without payload and without per_page or q the body is as before.
	plain := start(t, Config{Endpoints: map[string]Endpoint{EPProducts: {Latency: fixedMS(0)}}})
	old, _ := getJSON(t, "http://"+plain.HTTPAddr+"/api/products?page=2")
	if _, ok := old["next"]; ok || len(old["items"].([]any)) != 20 {
		t.Errorf("default listing changed: %v", old["next"])
	}
}

// waitFor polls cond for up to a second.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// M5: idle timeout, Connection: close after N requests, a connection cap,
// and their counts.
func TestHTTPConnectionBehaviour(t *testing.T) {
	s := start(t, Config{
		Endpoints: map[string]Endpoint{EPProduct: {Latency: fixedMS(0)}},
		HTTP:      &HTTPConn{IdleTimeout: Duration(80 * time.Millisecond), MaxRequestsPerConn: 3, MaxConns: 2},
	})
	url := "http://" + s.HTTPAddr + "/api/products/1"
	tr := &http.Transport{}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr}
	var closes []bool
	for range 3 {
		res, err := client.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		closes = append(closes, res.Close)
	}
	if !slices.Equal(closes, []bool{false, false, true}) {
		t.Fatalf("Connection: close on %v, want the third", closes)
	}
	conns := func() HTTPConnStats { return *s.Snapshot().Connections.HTTP }
	waitFor(t, "the closed connection", func() bool { return conns().ClosedMaxRequests == 1 })
	// One request, then idle past the timeout: the server closes it.
	res, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	waitFor(t, "the idle close", func() bool { return conns().ClosedIdle == 1 })
	// Two connections held open; a third is refused.
	for range 2 {
		c, err := net.Dial("tcp", s.HTTPAddr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	waitFor(t, "two active", func() bool { return conns().Active == 2 })
	c, err := net.Dial("tcp", s.HTTPAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("the third connection was served")
	}
	got := conns()
	if got.Refused != 1 || got.Accepted != 4 || got.Peak != 2 {
		t.Fatalf("connections %+v, want refused 1, accepted 4, peak 2", got)
	}
	s.Reset()
	if got := conns(); got.Accepted != 0 || got.Peak != 2 || got.Active != 2 {
		t.Fatalf("after reset %+v", got)
	}
}

// M6: the stream limit holds a second stream back; MaxConnectionAge ends
// a connection, and the client opens another.
func TestGRPCLimits(t *testing.T) {
	s := start(t, Config{
		Endpoints: map[string]Endpoint{EPGRPCEcho: {Latency: fixedMS(0)}, EPGRPCTalk: {Latency: fixedMS(0)}},
		GRPC:      &GRPCConn{MaxConcurrentStreams: 1, MaxConnectionAge: Duration(300 * time.Millisecond), MaxConnectionAgeGrace: Duration(100 * time.Millisecond)},
	})
	conn, err := grpc.NewClient(s.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, TalkMethod, grpc.CallContentSubtype(rawstream.CodecName))
	if err != nil {
		t.Fatal(err)
	}
	frame := []byte("x")
	if err := held.SendMsg(&frame); err != nil {
		t.Fatal(err)
	}
	if err := held.RecvMsg(&frame); err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelShort()
	echo := refserverv1.NewEchoServiceClient(conn)
	if _, err := echo.Echo(short, &refserverv1.EchoRequest{}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("second stream past the limit: %v, want DEADLINE_EXCEEDED", err)
	}
	_ = held.CloseSend()
	_ = held.RecvMsg(&frame)
	waitFor(t, "the aged connection to close", func() bool { return s.Snapshot().Connections.GRPC.Closed >= 1 })
	if _, err := echo.Echo(ctx, &refserverv1.EchoRequest{}); err != nil {
		t.Fatalf("echo after the connection aged out: %v", err)
	}
	if g := s.Snapshot().Connections.GRPC; g.Accepted < 2 || g.Peak != 1 {
		t.Fatalf("grpc connections %+v, want a second accepted, peak 1", g)
	}
}

func dialWS(t *testing.T, s *Server) (*websocket.Conn, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	c, _, err := websocket.Dial(ctx, "ws://"+s.HTTPAddr+"/ws/chat", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	c.SetReadLimit(1 << 22)
	return c, ctx
}

// M7: pushes arrive unasked; acks still answer messages; ws.push counts
// what was written.
func TestWSPushAndAcks(t *testing.T) {
	s := start(t, Config{
		Endpoints: map[string]Endpoint{EPWSMessage: {Latency: fixedMS(1)}},
		WS:        &WSConn{PingInterval: Duration(20 * time.Millisecond), Push: &WSPush{Every: fixedMS(20), Size: 200}},
	})
	c, ctx := dialWS(t, s)
	if err := c.Write(ctx, websocket.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	var pushes, acks int
	for pushes < 5 || acks < 1 {
		_, msg, err := c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case strings.Contains(string(msg), `"type":"msg"`):
			pushes++
			if len(msg) != 200 {
				t.Fatalf("push of %d bytes, want 200", len(msg))
			}
		case strings.Contains(string(msg), `"ack"`):
			acks++
		}
	}
	_ = c.Close(websocket.StatusNormalClosure, "")
	waitFor(t, "the session end", func() bool { return s.Snapshot().WS.ClosesByCode["client"] == 1 })
	snap := s.Snapshot()
	if p := snap.Endpoints[EPWSPush]; p.Count < 5 || p.BytesOut != p.Count*200 {
		t.Errorf("ws.push %+v", p)
	}
	if m := snap.Endpoints[EPWSMessage]; m.Count != 1 || m.Errors != 0 {
		t.Errorf("ws.message %+v", m)
	}
	if snap.WS.Peak != 1 || snap.WS.Active != 0 || snap.WS.ClosesByCode["ping_timeout"] != 0 {
		t.Errorf("ws %+v", snap.WS)
	}
}

// M7: the server closes idle (1001) and expired (1012) sessions, and
// refuses an upgrade past maxConns.
func TestWSServerCloses(t *testing.T) {
	s := start(t, Config{WS: &WSConn{IdleTimeout: Duration(60 * time.Millisecond), MaxConns: 1}})
	c, ctx := dialWS(t, s)
	if _, _, err := websocket.Dial(ctx, "ws://"+s.HTTPAddr+"/ws/chat", nil); err == nil {
		t.Fatal("a second session was admitted past maxConns 1")
	}
	if _, _, err := c.Read(ctx); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Fatalf("idle session: %v, want close 1001", err)
	}
	waitFor(t, "the idle close", func() bool { return s.Snapshot().WS.ClosesByCode["1001"] == 1 })
	snap := s.Snapshot()
	if snap.WS.Refused != 1 || snap.Endpoints[EPWSConnect].ErrorsByKind["refused"] != 1 {
		t.Errorf("refused: ws %+v, ws.connect %+v", snap.WS, snap.Endpoints[EPWSConnect])
	}

	s2 := start(t, Config{WS: &WSConn{MaxSession: &Latency{Kind: "fixed", Fixed: Duration(50 * time.Millisecond)}}})
	c2, ctx2 := dialWS(t, s2)
	if _, _, err := c2.Read(ctx2); websocket.CloseStatus(err) != websocket.StatusServiceRestart {
		t.Fatalf("expired session: %v, want close 1012", err)
	}
	waitFor(t, "the expiry", func() bool { return s2.Snapshot().WS.ClosesByCode["1012"] == 1 })
}

// M7: a client that does not read fills the session's queue and is
// closed with 1008.
func TestWSSlowConsumer(t *testing.T) {
	s := start(t, Config{WS: &WSConn{Push: &WSPush{Every: fixedMS(1), Size: 256 << 10}}})
	c, ctx := dialWS(t, s)
	time.Sleep(300 * time.Millisecond) // do not read: the socket buffers fill, then the queue
	for {
		_, _, err := c.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
				t.Fatalf("slow consumer: %v, want close 1008", err)
			}
			break
		}
	}
	waitFor(t, "the slow-consumer close", func() bool { return s.Snapshot().WS.ClosesByCode["1008"] == 1 })
}

// M8: each subscription's published, delivered, acked, dropped and
// backlog, with published = delivered + backlog + dropped.
func TestPubSubSubscriptionTruth(t *testing.T) {
	s := start(t, Config{
		Endpoints:     map[string]Endpoint{EPPubSubPublish: {Latency: fixedMS(0)}, EPPubSubPull: {Latency: fixedMS(0)}},
		Subscriptions: map[string]string{"a": "orders", "b": "orders"},
		QueueLimit:    4,
	})
	base := "http://" + s.PubSubAddr + "/v1/projects/p"
	msg := `{"data":"eA=="}`
	if code, _ := post(t, base+"/topics/orders:publish", "", `{"messages":[`+strings.Repeat(msg+",", 5)+msg+`]}`); code != 200 {
		t.Fatalf("publish %d", code)
	}
	code, out := post(t, base+"/subscriptions/a:pull", "", `{"maxMessages":3}`)
	recv, _ := out["receivedMessages"].([]any)
	if code != 200 || len(recv) != 3 {
		t.Fatalf("pull %d %v", code, out)
	}
	ack := recv[0].(map[string]any)["ackId"].(string)
	if code, _ := post(t, base+"/subscriptions/a:acknowledge", "", `{"ackIds":["`+ack+`","`+ack+`","nope:1"]}`); code != 200 {
		t.Fatal("ack")
	}
	subs := s.Snapshot().Subscriptions
	want := map[string]SubscriptionStats{
		"a": {Published: 6, Delivered: 3, Acked: 1, Dropped: 2, Backlog: 1},
		"b": {Published: 6, Delivered: 0, Acked: 0, Dropped: 2, Backlog: 4},
	}
	for name, w := range want {
		if subs[name] != w {
			t.Errorf("%s: %+v, want %+v", name, subs[name], w)
		}
	}
	s.Reset()
	if got := s.Snapshot().Subscriptions["b"]; got != (SubscriptionStats{Published: 4, Backlog: 4}) {
		t.Errorf("after reset b = %+v, want the backlog carried as published", got)
	}
}

// verify: hung requests are left out of the latency comparison, not the
// whole endpoint, and a server count above the client's is a mismatch
// (Typhon does not resend a request the server may have seen).
func TestVerifyErrorKinds(t *testing.T) {
	maps := []Mapping{{Endpoint: EPProduct, Steps: []string{"get"}}}
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPProduct: {
		Count: 100, Errors: 3, P50MS: 10, P95MS: 10, P99MS: 990, MeanMS: 20,
		ErrorsByKind: map[string]int64{"hang": 1, "reset": 1, "status_503": 1},
		ExceptHung:   &ExceptHung{Count: 99, Service: Timing{P50MS: 10, P95MS: 10, P99MS: 10, MeanMS: 10}},
	}}}
	clientHist := func(ms int64) *hdr.Histogram {
		h := hdr.New(1_000, int64(time.Hour), 3)
		_ = h.RecordValues(ms*1e6, 99)
		_ = h.RecordValue(1e9) // the hung request, timed to the client's timeout
		return h
	}
	sum := ClientSummary{
		Metrics:    map[string]clientMetric{"get.latency_nano": {Count: 100, Errors: 3, P50MS: 10, P95MS: 10, P99MS: 1000, MeanMS: 20}},
		Histograms: map[string]*hdr.Histogram{"get.latency_nano": clientHist(10)},
	}
	rows := Compare(sum, snap, maps, DefaultTolerance)
	if !rows[0].OK() || !strings.Contains(rows[0].Note, "without the 1 requests that hung") || rows[0].Client[2] > 11 {
		t.Fatalf("row %+v", rows[0])
	}
	// The answered requests are still compared: 30 ms against 10 ms fails.
	sum.Histograms["get.latency_nano"] = clientHist(30)
	if rows := Compare(sum, snap, maps, DefaultTolerance); rows[0].OK() {
		t.Fatal("a 20 ms latency gap passed because one request hung")
	}
	// Without the client's histogram the hung requests cannot be left out.
	sum.Histograms = nil
	if rows := Compare(sum, snap, maps, DefaultTolerance); !rows[0].OK() || !strings.Contains(rows[0].Note, "latency not compared") {
		t.Fatalf("row %+v", rows[0])
	}
	sum.Metrics["get.latency_nano"] = clientMetric{Count: 99, Errors: 2}
	if rows := Compare(sum, snap, maps, DefaultTolerance); rows[0].OK() {
		t.Fatal("a request the server counted and the client did not passed as a resend")
	}
	sum.Metrics["get.latency_nano"] = clientMetric{Count: 100, Errors: 1}
	if rows := Compare(sum, snap, maps, DefaultTolerance); rows[0].OK() {
		t.Fatal("an error mismatch with equal counts passed")
	}
}

// /mock/stats gives the times without the hung requests beside the full
// ones, so verify can compare the rest.
func TestStatsExceptHung(t *testing.T) {
	s := newStats()
	for range 9 {
		s.Observe(EPProduct, Observation{Service: 10 * time.Millisecond, Total: 10 * time.Millisecond})
	}
	if s.Snapshot().Endpoints[EPProduct].ExceptHung != nil {
		t.Fatal("except_hung without a hung request")
	}
	s.Observe(EPProduct, Observation{Service: 2 * time.Second, Total: 2 * time.Second, Failed: true, Kind: "hang"})
	e := s.Snapshot().Endpoints[EPProduct]
	if e.ExceptHung == nil || e.ExceptHung.Count != 9 || e.ExceptHung.Service.MaxMS > 11 || e.ExceptHung.Total.MeanMS > 11 || e.MaxMS < 1900 {
		t.Fatalf("snapshot %+v except hung %+v", e, e.ExceptHung)
	}
}
