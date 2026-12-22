package mockserver

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/grpc/codes"
)

// Pauses are process-wide stalls (a GC pause, a compaction, a noisy
// neighbour): every Every, give or take Jitter, the whole server stops for
// a drawn Duration. A request that would finish inside a pause waits for
// it to end; one that starts inside a pause waits before it begins.
type Pauses struct {
	Every    Duration `json:"every" yaml:"every"`
	Jitter   Duration `json:"jitter,omitempty" yaml:"jitter,omitempty"`
	Duration Latency  `json:"duration" yaml:"duration"`
}

func (p *Pauses) validate() error {
	if p == nil {
		return nil
	}
	if p.Every <= 0 {
		return errors.New("every must be positive")
	}
	if p.Jitter < 0 || p.Jitter >= p.Every {
		return errors.New("jitter must be within 0..every")
	}
	if err := p.Duration.validate(); err != nil {
		return fmt.Errorf("duration: %w", err)
	}
	return nil
}

// Warmup multiplies every service time by a factor that falls linearly
// from Factor to 1 over Duration from the server's start (and from each
// POST /mock/reset): a cold JIT, cold caches, a pool still filling.
type Warmup struct {
	Duration Duration `json:"duration" yaml:"duration"`
	Factor   float64  `json:"factor" yaml:"factor"`
}

func (w *Warmup) validate() error {
	if w == nil {
		return nil
	}
	if w.Duration <= 0 {
		return errors.New("duration must be positive")
	}
	if !(w.Factor >= 1) || math.IsInf(w.Factor, 0) {
		return errors.New("factor must be at least 1")
	}
	return nil
}

// Payload sizes the shop's product descriptions: each product's length in
// bytes is drawn, from the seed and its id, from a lognormal with this
// median and p99, so a page of products is 3-40 KB and the same for a
// given seed and page.
type Payload struct {
	DescriptionMedian int `json:"descriptionMedian" yaml:"descriptionMedian"`
	DescriptionP99    int `json:"descriptionP99" yaml:"descriptionP99"`
}

func (p *Payload) validate() error {
	if p == nil {
		return nil
	}
	if p.DescriptionMedian < 1 || p.DescriptionP99 < p.DescriptionMedian {
		return errors.New("needs 1 <= descriptionMedian <= descriptionP99")
	}
	if p.DescriptionP99 > 1<<20 {
		return errors.New("descriptionP99 must be at most 1 MiB")
	}
	return nil
}

// HTTPConn is the shop HTTP listener's connection behaviour.
type HTTPConn struct {
	// IdleTimeout closes a keep-alive connection idle this long (default
	// 2m).
	IdleTimeout Duration `json:"idleTimeout,omitempty" yaml:"idleTimeout,omitempty"`
	// MaxRequestsPerConn, when set, answers a connection's Nth request
	// with Connection: close.
	MaxRequestsPerConn int `json:"maxRequestsPerConn,omitempty" yaml:"maxRequestsPerConn,omitempty"`
	// MaxConns, when set, closes at once a connection accepted while this
	// many are open.
	MaxConns int `json:"maxConns,omitempty" yaml:"maxConns,omitempty"`
	// Gzip, when set, compresses answers for clients that accept it (see
	// Gzip).
	Gzip *Gzip `json:"gzip,omitempty" yaml:"gzip,omitempty"`
}

func (h *HTTPConn) validate() error {
	if h == nil {
		return nil
	}
	if h.IdleTimeout < 0 || h.MaxRequestsPerConn < 0 || h.MaxConns < 0 {
		return errors.New("idleTimeout, maxRequestsPerConn and maxConns must not be negative")
	}
	return h.Gzip.validate()
}

// GRPCConn is the gRPC server's transport limits. Zero keeps the
// library's default.
type GRPCConn struct {
	MaxConcurrentStreams  uint32   `json:"maxConcurrentStreams,omitempty" yaml:"maxConcurrentStreams,omitempty"`
	MaxConnectionAge      Duration `json:"maxConnectionAge,omitempty" yaml:"maxConnectionAge,omitempty"`
	MaxConnectionAgeGrace Duration `json:"maxConnectionAgeGrace,omitempty" yaml:"maxConnectionAgeGrace,omitempty"`
	// KeepaliveMinTime is the shortest client keep-alive ping interval
	// allowed; a client that pings more often is sent GOAWAY.
	KeepaliveMinTime Duration `json:"keepaliveMinTime,omitempty" yaml:"keepaliveMinTime,omitempty"`
	// Feed shapes the server-streaming Feed method (see Feed).
	Feed *Feed `json:"feed,omitempty" yaml:"feed,omitempty"`
}

func (g *GRPCConn) validate() error {
	if g == nil {
		return nil
	}
	if g.MaxConnectionAge < 0 || g.MaxConnectionAgeGrace < 0 || g.KeepaliveMinTime < 0 {
		return errors.New("durations must not be negative")
	}
	return g.Feed.validate()
}

// WSConn is the WebSocket chat's session behaviour.
type WSConn struct {
	// PingInterval, when set, pings each session this often; a session
	// that does not answer within the interval is closed (1001).
	PingInterval Duration `json:"pingInterval,omitempty" yaml:"pingInterval,omitempty"`
	// IdleTimeout closes (1001) a session that sent nothing this long.
	IdleTimeout Duration `json:"idleTimeout,omitempty" yaml:"idleTimeout,omitempty"`
	// MaxSession, when set, is each session's drawn lifetime, after which
	// it is closed with 1012 (service restart).
	MaxSession *Latency `json:"maxSession,omitempty" yaml:"maxSession,omitempty"`
	// Push, when set, sends each session unsolicited messages.
	Push *WSPush `json:"push,omitempty" yaml:"push,omitempty"`
	// MaxConns, when set, answers an upgrade past this many open sessions
	// with 503.
	MaxConns int `json:"maxConns,omitempty" yaml:"maxConns,omitempty"`
}

// WSPush is unsolicited traffic: other users' messages, each Size bytes,
// spaced by a draw from Every.
type WSPush struct {
	Every Latency `json:"every" yaml:"every"`
	Size  int     `json:"size" yaml:"size"`
}

func (w *WSConn) validate() error {
	if w == nil {
		return nil
	}
	if w.PingInterval < 0 || w.IdleTimeout < 0 || w.MaxConns < 0 {
		return errors.New("pingInterval, idleTimeout and maxConns must not be negative")
	}
	if w.MaxSession != nil {
		if err := w.MaxSession.validate(); err != nil {
			return fmt.Errorf("maxSession: %w", err)
		}
	}
	if w.Push != nil {
		if err := w.Push.Every.validate(); err != nil {
			return fmt.Errorf("push.every: %w", err)
		}
		if w.Push.Every.Quantile(0.5) < time.Millisecond {
			return errors.New("push.every: median must be at least 1ms")
		}
		if w.Push.Size < 32 || w.Push.Size > 1<<20 {
			return errors.New("push.size must be within 32..1048576")
		}
	}
	return nil
}

// ErrorSpec is one kind of scripted error and its rate. The first entry
// of an endpoint's list whose cumulative rate covers the draw wins.
type ErrorSpec struct {
	Rate float64 `json:"rate" yaml:"rate"`
	// Kind is status, reset, hang, truncate or close (see the guide for
	// which protocols take which).
	Kind string `json:"kind" yaml:"kind"`
	// Status is the HTTP status of kind status (default 503).
	Status int `json:"status,omitempty" yaml:"status,omitempty"`
	// Code is the gRPC code of kind status (UNAVAILABLE,
	// RESOURCE_EXHAUSTED, DEADLINE_EXCEEDED or INTERNAL; default
	// UNAVAILABLE), or the WebSocket close code of kind close (1011, 1012
	// or 1013).
	Code string `json:"code,omitempty" yaml:"code,omitempty"`
	// RetryAfter adds a Retry-After header (whole seconds, rounded up).
	RetryAfter Duration `json:"retryAfter,omitempty" yaml:"retryAfter,omitempty"`
	// After, when set, replaces the drawn service time: a slow failure.
	After Duration `json:"after,omitempty" yaml:"after,omitempty"`
	// For is how long kind hang holds the request (default 30s) before
	// closing it without an answer, unless the client gives up first.
	For Duration `json:"for,omitempty" yaml:"for,omitempty"`
}

// Burst raises an endpoint's error rates by Factor inside windows of
// Duration, every Every give or take Jitter.
type Burst struct {
	Every    Duration `json:"every" yaml:"every"`
	Jitter   Duration `json:"jitter,omitempty" yaml:"jitter,omitempty"`
	Duration Duration `json:"duration" yaml:"duration"`
	Factor   float64  `json:"factor" yaml:"factor"`
}

func (b *Burst) validate() error {
	if b == nil {
		return nil
	}
	if b.Every <= 0 || b.Duration <= 0 {
		return errors.New("every and duration must be positive")
	}
	if b.Jitter < 0 || b.Jitter >= b.Every {
		return errors.New("jitter must be within 0..every")
	}
	if !(b.Factor >= 1) || math.IsInf(b.Factor, 0) {
		return errors.New("factor must be at least 1")
	}
	return nil
}

var grpcCodes = map[string]codes.Code{
	"UNAVAILABLE":        codes.Unavailable,
	"RESOURCE_EXHAUSTED": codes.ResourceExhausted,
	"DEADLINE_EXCEEDED":  codes.DeadlineExceeded,
	"INTERNAL":           codes.Internal,
}

// errorKinds is which kinds each endpoint takes.
func errorKinds(ep string) []string {
	switch {
	case strings.HasPrefix(ep, "http."):
		return []string{"status", "reset", "hang", "truncate"}
	case ep == EPWSConnect:
		return []string{"status", "reset", "hang"}
	case ep == EPWSMessage:
		return []string{"status", "close", "reset"}
	case ep == EPGRPCEcho:
		return []string{"status", "hang"}
	case ep == EPGRPCTalk, ep == EPGRPCFeed:
		return []string{"status", "hang", "reset"}
	case ep == EPWSPush:
		return nil
	}
	return []string{"status"}
}

func validateErrors(ep string, list []ErrorSpec) error {
	var sum float64
	kinds := errorKinds(ep)
	for i, e := range list {
		if !(e.Rate >= 0 && e.Rate <= 1) {
			return fmt.Errorf("errors[%d]: rate must be within 0..1", i)
		}
		sum += e.Rate
		if !slices.Contains(kinds, e.Kind) {
			return fmt.Errorf("errors[%d]: kind %q: %s takes %s", i, e.Kind, ep, strings.Join(kinds, ", "))
		}
		if e.Status != 0 && (e.Status < 400 || e.Status > 599) {
			return fmt.Errorf("errors[%d]: status must be 4xx or 5xx", i)
		}
		if e.RetryAfter < 0 || e.After < 0 || e.For < 0 {
			return fmt.Errorf("errors[%d]: durations must not be negative", i)
		}
		if e.Kind == "hang" && e.After != 0 {
			return fmt.Errorf("errors[%d]: hang takes for, not after", i)
		}
		switch {
		case e.Kind == "close":
			if e.Code != "1011" && e.Code != "1012" && e.Code != "1013" {
				return fmt.Errorf("errors[%d]: close needs code 1011, 1012 or 1013", i)
			}
		case e.Kind == "status" && strings.HasPrefix(ep, "grpc."):
			if _, ok := grpcCodes[e.Code]; e.Code != "" && !ok {
				return fmt.Errorf("errors[%d]: code %q: want UNAVAILABLE, RESOURCE_EXHAUSTED, DEADLINE_EXCEEDED or INTERNAL", i, e.Code)
			}
		case e.Code != "":
			return fmt.Errorf("errors[%d]: code is for gRPC status and WebSocket close", i)
		}
	}
	if sum > 1+1e-9 {
		return fmt.Errorf("errors: rates sum to %g, more than 1", sum)
	}
	return nil
}

// failure is one resolved scripted error.
type failure struct {
	kind       string // status, reset, hang, truncate, close
	key        string // its errorsByKind key
	status     int
	code       codes.Code
	closeCode  websocket.StatusCode
	retryAfter string
	after      time.Duration
	hold       time.Duration
	rate       float64
}

// statusKeys are the errorsByKind keys of HTTP statuses 400-599, built
// once so the request path does not format them.
var statusKeys = func() []string {
	out := make([]string, 200)
	for i := range out {
		out[i] = "status_" + strconv.Itoa(400+i)
	}
	return out
}()

// statusKey is the errorsByKind key of an HTTP error status.
func statusKey(status int) string {
	if status >= 400 && status < 600 {
		return statusKeys[status-400]
	}
	return "failed"
}

func codeKey(c codes.Code) string { return "code_" + strings.ToUpper(codeName(c)) }

func codeName(c codes.Code) string {
	for name, v := range grpcCodes {
		if v == c {
			return name
		}
	}
	return c.String()
}

func newFailure(ep string, e ErrorSpec) *failure {
	f := &failure{kind: e.Kind, status: e.Status, after: e.After.d(), hold: e.For.d(), rate: e.Rate, code: codes.Unavailable}
	if f.status == 0 {
		f.status = 503
	}
	if c, ok := grpcCodes[e.Code]; ok {
		f.code = c
	}
	if e.RetryAfter > 0 {
		f.retryAfter = strconv.FormatInt(int64(math.Ceil(e.RetryAfter.d().Seconds())), 10)
	}
	if f.kind == "hang" && f.hold == 0 {
		f.hold = 30 * time.Second
	}
	switch {
	case f.kind == "close":
		n, _ := strconv.Atoi(e.Code)
		f.closeCode = websocket.StatusCode(n)
		f.key = "close_" + e.Code
	case f.kind != "status":
		f.key = f.kind
	case strings.HasPrefix(ep, "grpc."):
		f.key = codeKey(f.code)
	case ep == EPWSMessage:
		f.key = "error_frame"
	default:
		f.key = statusKey(f.status)
	}
	return f
}

// errorMix is an endpoint's list of scripted errors, drawn from its own
// stream so the latency stream is unchanged.
type errorMix struct {
	list []*failure
	mu   sync.Mutex
	rng  *rand.Rand
}

// pick draws whether this request fails and how, with every rate
// multiplied by factor (a burst).
func (m *errorMix) pick(factor float64) *failure {
	m.mu.Lock()
	u := m.rng.Float64()
	m.mu.Unlock()
	var cum float64
	for _, f := range m.list {
		cum += f.rate * factor
		if u < cum {
			return f
		}
	}
	return nil
}

// window is one pause or burst, as offsets from the timeline's start.
type window struct{ start, end time.Duration }

// schedule is a seeded sequence of windows (pauses, or one endpoint's
// bursts), drawn lazily as time passes. The window in force or next is
// read without a lock.
type schedule struct {
	kind, ep      string
	every, jitter time.Duration
	length        Latency
	factor        float64

	cur     atomic.Pointer[window]
	mu      sync.Mutex
	rng     *rand.Rand
	history []window
}

// maxEvents caps the windows /mock/stats lists.
const maxEvents = 1000

// start draws the first window and returns s. Call it once, after setting
// the fields above cur and before any other method.
func (s *schedule) start() *schedule {
	w := s.next(0)
	s.cur.Store(&w)
	return s
}

// next draws the window after one that ended at from.
func (s *schedule) next(from time.Duration) window {
	gap := s.every
	if s.jitter > 0 {
		gap += time.Duration((s.rng.Float64()*2 - 1) * float64(s.jitter))
	}
	start := from + max(gap, time.Millisecond)
	return window{start: start, end: start + max(s.length.draw(s.rng), time.Microsecond)}
}

// at returns the window in force at el, if any.
func (s *schedule) at(el time.Duration) (window, bool) {
	w := s.cur.Load()
	if el < w.end {
		return *w, el >= w.start
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w = s.advance(el)
	return *w, el >= w.start
}

// advance moves past every window that ended by el; s.mu held.
func (s *schedule) advance(el time.Duration) *window {
	w := s.cur.Load()
	for el >= w.end {
		if len(s.history) < maxEvents {
			s.history = append(s.history, *w)
		}
		n := s.next(w.start)
		if n.start < w.end {
			// Windows do not overlap: a long one pushes the next back.
			n.end += w.end - n.start
			n.start = w.end
		}
		w = &n
		s.cur.Store(w)
	}
	return w
}

// events is the windows begun by el.
func (s *schedule) events(el time.Duration) []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.advance(el)
	out := make([]Event, 0, len(s.history)+1)
	for _, h := range s.history {
		out = append(out, Event{Kind: s.kind, Endpoint: s.ep, StartMS: ms(int64(h.start)), EndMS: ms(int64(h.end))})
	}
	if el >= w.start {
		out = append(out, Event{Kind: s.kind, Endpoint: s.ep, StartMS: ms(int64(w.start)), EndMS: ms(int64(w.end))})
	}
	return out
}

// Event is one pause or burst window, in ms since the last reset.
type Event struct {
	Kind     string  `json:"kind"`
	Endpoint string  `json:"endpoint,omitempty"`
	StartMS  float64 `json:"startMs"`
	EndMS    float64 `json:"endMs"`
}

// timeline is the clock the time-driven behaviour runs on: it starts at
// Start and restarts at POST /mock/reset, with every schedule redrawn from
// the seed.
type timeline struct {
	start  time.Time
	pauses *schedule
	bursts map[string]*schedule
	warmup *Warmup
}

func newTimeline(c Config, seed uint64) *timeline {
	t := &timeline{start: time.Now(), warmup: c.Warmup, bursts: map[string]*schedule{}}
	if p := c.Pauses; p != nil {
		t.pauses = (&schedule{
			kind:   "pause",
			every:  p.Every.d(),
			jitter: p.Jitter.d(),
			length: p.Duration,
			factor: 1,
			rng:    rand.New(rand.NewPCG(streamSeed(seed, "#pause"))),
		}).start()
	}
	for name, e := range c.Endpoints {
		if b := e.Burst; b != nil {
			t.bursts[name] = (&schedule{
				kind:   "burst",
				ep:     name,
				every:  b.Every.d(),
				jitter: b.Jitter.d(),
				length: Latency{Kind: "fixed", Fixed: b.Duration},
				factor: b.Factor,
				rng:    rand.New(rand.NewPCG(streamSeed(seed, name+"#burst"))),
			}).start()
		}
	}
	return t
}

func (t *timeline) elapsed() time.Duration { return time.Since(t.start) }

// warm scales a service time by the warm-up factor at el.
func (t *timeline) warm(d time.Duration, el time.Duration) time.Duration {
	w := t.warmup
	if w == nil || el >= w.Duration.d() || d <= 0 {
		return d
	}
	f := w.Factor - (w.Factor-1)*float64(el)/float64(w.Duration)
	return time.Duration(float64(d) * f)
}

// burstFactor is ep's error-rate multiplier at el.
func (t *timeline) burstFactor(ep string, el time.Duration) float64 {
	s := t.bursts[ep]
	if s == nil {
		return 1
	}
	if _, in := s.at(el); in {
		return s.factor
	}
	return 1
}

// pausedUntil is how long a request at el must wait for a pause to end.
func (t *timeline) pausedUntil(el time.Duration) time.Duration {
	if t.pauses == nil {
		return 0
	}
	if w, in := t.pauses.at(el); in {
		return w.end - el
	}
	return 0
}

// events is every window begun since the clock started, oldest first, at
// most maxEvents.
func (t *timeline) events() []Event {
	el := t.elapsed()
	var out []Event
	if t.pauses != nil {
		out = append(out, t.pauses.events(el)...)
	}
	for _, s := range t.bursts {
		out = append(out, s.events(el)...)
	}
	slices.SortFunc(out, func(a, b Event) int {
		if a.StartMS != b.StartMS {
			if a.StartMS < b.StartMS {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Endpoint, b.Endpoint)
	})
	if len(out) > maxEvents {
		out = out[:maxEvents]
	}
	return out
}
