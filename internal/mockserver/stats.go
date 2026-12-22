package mockserver

import (
	"fmt"
	"io"
	"maps"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	"github.com/dipjyotimetia/typhon/internal/engine/export"
)

// bucketBounds are the /metrics histogram bounds, in seconds: the load
// generator's request-duration buckets, so the two histograms estimate
// percentiles with the same resolution and a dashboard compares like with
// like.
var bucketBounds = export.DurationBuckets

// endpointStats is one endpoint's server-side record: every request's
// service time (the handler's work, from after any queueing for a worker
// to the response being handed to the transport), exact to three
// significant digits, and beside it the time queued for a worker and the
// total (handler entry to the response written). Each endpoint has its own
// lock, so endpoints do not contend.
type endpointStats struct {
	mu        sync.Mutex
	hist      *hdr.Histogram
	queueHist *hdr.Histogram
	totalHist *hdr.Histogram
	count     int64
	errors    int64
	rejected  int64
	cancelled int64
	bytesIn   int64
	bytesOut  int64
	sumNS     int64
	queueNS   int64
	totalNS   int64
	buckets   []int64 // counts per bucketBounds slot (not cumulative); the last is +Inf
	// The same service and total times without the requests the client
	// may time differently (timedApart), so the other requests can still
	// be compared (ExceptHung, ExceptErrorFrames). An endpoint has hangs
	// or error frames, never both.
	nhHist      *hdr.Histogram
	nhTotalHist *hdr.Histogram
	nhCount     int64 // requests served, not timed apart
	nhAll       int64 // requests, not timed apart
	nhSumNS     int64
	nhTotalNS   int64
	// byKind counts errors by kind; it is nil until the first error.
	byKind   map[string]int64
	stalled  int64
	stallNS  int64
	stallMax int64
	// Utilisation of the capacity's workers at each acquire, and the time
	// contention added.
	utilN, contN    int64
	utilSum, utilMx float64
	contNS          int64
	// Answers sent gzip-compressed, and every answer's plain size.
	compressed, outPlain int64
	// tokenInvalid is the 401s for a missing or invalid token.
	tokenInvalid int64
	// unanswered is the messages read but not answered.
	unanswered int64
	// apart is the requests timedApart left out of the nh figures.
	apart int64
}

func newEndpointStats() *endpointStats {
	e := &endpointStats{}
	e.reset()
	return e
}

func (e *endpointStats) reset() {
	if e.hist == nil {
		e.hist = hdr.New(1_000, int64(time.Hour), 3)
		e.queueHist = hdr.New(1_000, int64(time.Hour), 3)
		e.totalHist = hdr.New(1_000, int64(time.Hour), 3)
		e.nhHist = hdr.New(1_000, int64(time.Hour), 3)
		e.nhTotalHist = hdr.New(1_000, int64(time.Hour), 3)
	} else {
		e.hist.Reset()
		e.queueHist.Reset()
		e.totalHist.Reset()
		e.nhHist.Reset()
		e.nhTotalHist.Reset()
	}
	e.nhCount, e.nhAll, e.nhSumNS, e.nhTotalNS = 0, 0, 0, 0
	e.count, e.errors, e.rejected, e.cancelled, e.bytesIn, e.bytesOut = 0, 0, 0, 0, 0, 0
	e.sumNS, e.queueNS, e.totalNS = 0, 0, 0
	e.byKind, e.stalled, e.stallNS, e.stallMax = nil, 0, 0, 0
	e.utilN, e.contN, e.utilSum, e.utilMx, e.contNS = 0, 0, 0, 0, 0
	e.compressed, e.outPlain, e.tokenInvalid, e.unanswered, e.apart = 0, 0, 0, 0, 0
	e.buckets = make([]int64, len(bucketBounds)+1)
}

// Stats keeps per-endpoint server-side truth.
type Stats struct {
	// mu guards started and the eps map; each endpoint's figures have
	// their own lock.
	mu      sync.RWMutex
	started time.Time
	eps     map[string]*endpointStats
}

func newStats() *Stats {
	s := &Stats{started: time.Now(), eps: make(map[string]*endpointStats, len(EndpointNames))}
	for _, n := range EndpointNames {
		s.eps[n] = newEndpointStats()
	}
	return s
}

// Reset forgets everything recorded.
func (s *Stats) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started = time.Now()
	for _, e := range s.eps {
		e.mu.Lock()
		e.reset()
		e.mu.Unlock()
	}
}

// Observation is one handled request.
type Observation struct {
	// Service is the handler's work, without time queued for a worker.
	Service time.Duration
	// Queue is the time spent waiting for a worker (0 without a capacity).
	Queue time.Duration
	// Total is handler entry to the response written: queueing, reading
	// the request, service and writing the response.
	Total time.Duration
	// Failed marks an error answer; Rejected one the capacity turned away
	// (it is Failed too); Cancelled a request whose client went away
	// while it waited for a worker or was being served, which got no
	// answer (an error too).
	Failed, Rejected, Cancelled bool
	// Unanswered marks a stream's message (grpc.talk, ws.message) that got
	// no reply of its own: the stream ended instead. A Cancelled one is
	// unanswered without it.
	Unanswered bool
	In, Out    int
	// Kind is the error's errorsByKind key (status_503, reset, hang, ...).
	// Left empty, a rejected request counts as rejected, a cancelled one
	// as cancelled and any other error as failed.
	Kind string
	// Stall is how much of Service the request spent waiting out a pause.
	Stall time.Duration
	// Compressed marks a gzip answer; OutPlain is then its body's size
	// before compression (Out is the bytes sent).
	Compressed bool
	OutPlain   int
}

// Record adds one handled request that did not queue: its total is its
// service time.
func (s *Stats) Record(ep string, service time.Duration, failed bool, in, out int) {
	s.Observe(ep, Observation{Service: service, Total: service, Failed: failed, In: in, Out: out})
}

func (s *Stats) endpoint(ep string) *endpointStats {
	s.mu.RLock()
	e := s.eps[ep]
	s.mu.RUnlock()
	if e != nil {
		return e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if e = s.eps[ep]; e == nil {
		e = newEndpointStats()
		s.eps[ep] = e
	}
	return e
}

// utilised records the share of ep's workers busy when a request got one,
// and the time contention added to its service time.
func (s *Stats) utilised(ep string, u float64, extra time.Duration) {
	e := s.endpoint(ep)
	e.mu.Lock()
	e.utilN++
	e.utilSum += u
	e.utilMx = max(e.utilMx, u)
	if extra > 0 {
		e.contN++
		e.contNS += extra.Nanoseconds()
	}
	e.mu.Unlock()
}

// refusedToken records that one of ep's 401s was for a missing or invalid
// token, not an expired one.
func (s *Stats) refusedToken(ep string) {
	e := s.endpoint(ep)
	e.mu.Lock()
	e.tokenInvalid++
	e.mu.Unlock()
}

// timedApart reports whether the client may time o differently from the
// server with both right: a hang, which ends when the client gives up or
// the hold ends, and an error frame on ws.message (a scripted one, or the
// capacity's), which a receive that does not know it for a failure (no
// failOn) drops, to wait on until its timeout.
func timedApart(ep string, o Observation) bool {
	return o.Kind == "hang" || ep == EPWSMessage && (o.Kind == "error_frame" || o.Rejected)
}

// Observe adds one handled request. A rejected or cancelled request
// counts, as an error, in the count, its queue and total times, but not in
// the service time (histogram, sum and buckets): it was never served (or
// not to the end), and its short service time would pull the service
// percentiles down.
func (s *Stats) Observe(ep string, o Observation) {
	ns := max(o.Service.Nanoseconds(), 0)
	qns := max(o.Queue.Nanoseconds(), 0)
	tns := max(o.Total.Nanoseconds(), ns+qns)
	slot := sort.SearchFloat64s(bucketBounds, o.Service.Seconds())
	e := s.endpoint(ep)
	e.mu.Lock()
	defer e.mu.Unlock()
	if !o.Rejected && !o.Cancelled {
		_ = e.hist.RecordValue(max(ns, 1_000))
		e.sumNS += ns
		e.buckets[slot]++
	}
	_ = e.queueHist.RecordValue(qns)
	_ = e.totalHist.RecordValue(max(tns, 1_000))
	if timedApart(ep, o) {
		e.apart++
	} else {
		if !o.Rejected && !o.Cancelled {
			_ = e.nhHist.RecordValue(max(ns, 1_000))
			e.nhSumNS += ns
			e.nhCount++
		}
		_ = e.nhTotalHist.RecordValue(max(tns, 1_000))
		e.nhTotalNS += tns
		e.nhAll++
	}
	e.count++
	if o.Failed || o.Rejected || o.Cancelled {
		e.errors++
		k := o.Kind
		switch {
		case k != "":
		case o.Rejected:
			k = "rejected"
		case o.Cancelled:
			k = "cancelled"
		default:
			k = "failed"
		}
		if e.byKind == nil {
			e.byKind = make(map[string]int64, 4)
		}
		e.byKind[k]++
	}
	if o.Stall > 0 {
		e.stalled++
		e.stallNS += o.Stall.Nanoseconds()
		e.stallMax = max(e.stallMax, o.Stall.Nanoseconds())
	}
	if o.Unanswered || o.Cancelled {
		e.unanswered++
	}
	if o.Rejected {
		e.rejected++
	}
	if o.Cancelled {
		e.cancelled++
	}
	e.bytesIn += int64(o.In)
	e.bytesOut += int64(o.Out)
	if o.Compressed {
		e.compressed++
		e.outPlain += int64(o.OutPlain)
	} else {
		e.outPlain += int64(o.Out)
	}
	e.queueNS += qns
	e.totalNS += tns
}

// EndpointSnapshot is one endpoint's totals, in milliseconds. The
// top-level latency figures are service time of the requests served
// (Count - Rejected - Cancelled); Queue and Total, over every request
// rejected and cancelled ones included, break out the time waiting for a worker and handler entry to
// response written.
type EndpointSnapshot struct {
	Count  int64 `json:"count"`
	Errors int64 `json:"errors"`
	// Rejected is how many of Errors the endpoint's capacity turned away.
	Rejected int64 `json:"rejected"`
	// Cancelled is how many of Errors the client gave up on (it went
	// away) while they waited for a worker or were served.
	Cancelled int64 `json:"cancelled"`
	// Unanswered is, on a stream endpoint (grpc.talk, ws.message), how
	// many of Errors the server read but sent no reply to, because the
	// stream or session ended instead: scripted statuses and closes, and
	// rejected (grpc.talk) and cancelled messages. Those two endpoints
	// always have it, 0 included; without it (another endpoint, an older
	// server) the number is not known.
	Unanswered *int64  `json:"unanswered,omitempty"`
	BytesIn    int64   `json:"bytes_in"`
	BytesOut   int64   `json:"bytes_out"`
	RatePerS   float64 `json:"rate_per_s"`
	MeanMS     float64 `json:"mean_ms"`
	P50MS      float64 `json:"p50_ms"`
	P90MS      float64 `json:"p90_ms"`
	P95MS      float64 `json:"p95_ms"`
	P99MS      float64 `json:"p99_ms"`
	MaxMS      float64 `json:"max_ms"`
	Queue      Timing  `json:"queue"`
	Total      Timing  `json:"total"`
	// ErrorsByKind splits Errors by kind: status_<code>, code_<gRPC code>,
	// reset, hang, truncate, close_<code>, error_frame, refused,
	// rejected, cancelled, failed. Its values sum to Errors.
	ErrorsByKind map[string]int64 `json:"errorsByKind,omitempty"`
	// TokenInvalid is how many of the status_401 were for a token that is
	// missing or that the server did not issue; the others had expired or
	// were scripted.
	TokenInvalid int64 `json:"tokenInvalid,omitempty"`
	// Stalled is the requests that waited out a pause.
	Stalled *Stalled `json:"stalled,omitempty"`
	// ExceptHung is the service and total times without the requests
	// that hung, present when any did: a hang lasts until the client
	// gives up or the hold ends, which the two sides time differently,
	// so `typhon mock-server verify` compares the other requests.
	ExceptHung *ExceptHung `json:"except_hung,omitempty"`
	// ExceptErrorFrames is the same without the messages answered with
	// an error frame (ws.message only), present when any were: a client
	// that does not know the frame for a failure waits on to its timeout.
	ExceptErrorFrames *ExceptErrorFrames `json:"except_error_frames,omitempty"`
	// Utilisation is the share of the capacity's workers busy (the
	// request included) each time a request got one: its mean and max.
	// Present with a capacity.
	Utilisation *Utilisation `json:"utilisation,omitempty"`
	// Contention is the requests whose service time the capacity's
	// contention stretched, and the time it added (in their service time).
	Contention *ContentionStats `json:"contention,omitempty"`
	// Compressed is the answers sent gzip-compressed, present when any
	// were; OutUncompressed is then bytes_out as it would have been
	// without compression.
	Compressed      int64 `json:"compressed,omitempty"`
	OutUncompressed int64 `json:"outUncompressed,omitempty"`
}

// Utilisation is a capacity's busy share, 0..1.
type Utilisation struct {
	Mean float64 `json:"mean"`
	Max  float64 `json:"max"`
}

// ContentionStats is the time contention added.
type ContentionStats struct {
	Count   int64   `json:"count"`
	TotalMS float64 `json:"totalMs"`
}

// ExceptHung is an endpoint's times over the requests that did not hang.
type ExceptHung struct {
	// Count is the requests served (not hung, rejected or cancelled),
	// which Service covers; Total covers every request that did not hang.
	Count   int64  `json:"count"`
	Service Timing `json:"service"`
	Total   Timing `json:"total"`
}

// ExceptErrorFrames is ws.message's times over the messages not answered
// with an error frame.
type ExceptErrorFrames struct {
	// ErrorFrames is how many were: scripted ones and rejections.
	ErrorFrames int64 `json:"errorFrames"`
	ExceptHung
}

// Stalled is how many requests a pause held, and for how long.
type Stalled struct {
	Count   int64   `json:"count"`
	TotalMS float64 `json:"totalMs"`
	MaxMS   float64 `json:"maxMs"`
}

// Timing is one time's mean and percentiles, in milliseconds.
type Timing struct {
	MeanMS float64 `json:"mean_ms"`
	P50MS  float64 `json:"p50_ms"`
	P90MS  float64 `json:"p90_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// timing summarises h. The histograms resolve 1 µs, so a value under
// that (a request that did not queue) reads as 0.
func timing(h *hdr.Histogram, sumNS, count int64) Timing {
	v := func(ns int64) float64 {
		if ns < 1_000 {
			return 0
		}
		return ms(ns)
	}
	return Timing{
		MeanMS: ms(sumNS / count),
		P50MS:  v(h.ValueAtQuantile(50)),
		P90MS:  v(h.ValueAtQuantile(90)),
		P95MS:  v(h.ValueAtQuantile(95)),
		P99MS:  v(h.ValueAtQuantile(99)),
		MaxMS:  v(h.Max()),
	}
}

// Snapshot is every endpoint that served at least one request.
type Snapshot struct {
	Since     time.Time                   `json:"since"`
	ElapsedS  float64                     `json:"elapsed_s"`
	Endpoints map[string]EndpointSnapshot `json:"endpoints"`
	// Events are the pause and burst windows begun since the last reset.
	Events []Event `json:"events,omitempty"`
	// Connections are the listeners' connection counts since the reset.
	Connections *Connections `json:"connections,omitempty"`
	// WS is the WebSocket sessions' counts since the reset.
	WS *WSStats `json:"ws,omitempty"`
	// Subscriptions are each Pub/Sub subscription's message counts.
	Subscriptions map[string]SubscriptionStats `json:"subscriptions,omitempty"`
	// Auth is the tokens issued and refused, with the auth section.
	Auth *AuthStats `json:"auth,omitempty"`
	// Feeds is the gRPC Feed streams, with the gRPC listener.
	Feeds *FeedStats `json:"feeds,omitempty"`
	// Workflows is the Temporal runs, with the temporal section.
	Workflows *WorkflowStats `json:"workflows,omitempty"`
}

func ms(ns int64) float64 { return math.Round(float64(ns)/1e3) / 1e3 }

// Snapshot returns the current totals.
func (s *Stats) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	el := time.Since(s.started).Seconds()
	out := Snapshot{Since: s.started.UTC(), ElapsedS: math.Round(el*1000) / 1000, Endpoints: map[string]EndpointSnapshot{}}
	for name, e := range s.eps {
		e.mu.Lock()
		if e.count > 0 {
			out.Endpoints[name] = EndpointSnapshot{
				Count:     e.count,
				Errors:    e.errors,
				Rejected:  e.rejected,
				Cancelled: e.cancelled,
				BytesIn:   e.bytesIn,
				BytesOut:  e.bytesOut,
				RatePerS:  math.Round(float64(e.count)/max(el, 1e-9)*100) / 100,
				MeanMS:    ms(e.sumNS / max(e.count-e.rejected-e.cancelled, 1)),
				P50MS:     ms(e.hist.ValueAtQuantile(50)),
				P90MS:     ms(e.hist.ValueAtQuantile(90)),
				P95MS:     ms(e.hist.ValueAtQuantile(95)),
				P99MS:     ms(e.hist.ValueAtQuantile(99)),
				MaxMS:     ms(e.hist.Max()),
				Queue:     timing(e.queueHist, e.queueNS, e.count),
				Total:     timing(e.totalHist, e.totalNS, e.count),
			}
			if name == EPGRPCTalk || name == EPWSMessage {
				snap := out.Endpoints[name]
				snap.Unanswered = new(e.unanswered)
				out.Endpoints[name] = snap
			}
			if e.byKind != nil {
				snap := out.Endpoints[name]
				snap.ErrorsByKind = maps.Clone(e.byKind)
				snap.TokenInvalid = e.tokenInvalid
				out.Endpoints[name] = snap
			}
			if e.apart > 0 && e.nhAll > 0 {
				snap := out.Endpoints[name]
				rest := ExceptHung{
					Count:   e.nhCount,
					Service: timing(e.nhHist, e.nhSumNS, max(e.nhCount, 1)),
					Total:   timing(e.nhTotalHist, e.nhTotalNS, e.nhAll),
				}
				if name == EPWSMessage {
					snap.ExceptErrorFrames = &ExceptErrorFrames{ErrorFrames: e.apart, ExceptHung: rest}
				} else {
					snap.ExceptHung = &rest
				}
				out.Endpoints[name] = snap
			}
			if e.compressed > 0 {
				snap := out.Endpoints[name]
				snap.Compressed, snap.OutUncompressed = e.compressed, e.outPlain
				out.Endpoints[name] = snap
			}
			if e.utilN > 0 {
				snap := out.Endpoints[name]
				snap.Utilisation = &Utilisation{Mean: math.Round(e.utilSum/float64(e.utilN)*1e4) / 1e4, Max: math.Round(e.utilMx*1e4) / 1e4}
				if e.contN > 0 {
					snap.Contention = &ContentionStats{Count: e.contN, TotalMS: ms(e.contNS)}
				}
				out.Endpoints[name] = snap
			}
			if e.stalled > 0 {
				snap := out.Endpoints[name]
				snap.Stalled = &Stalled{Count: e.stalled, TotalMS: ms(e.stallNS), MaxMS: ms(e.stallMax)}
				out.Endpoints[name] = snap
			}
		}
		e.mu.Unlock()
	}
	return out
}

func fmtFloat(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

// promRow is one endpoint's figures copied out under its lock.
type promRow struct {
	name, proto                                       string
	count, errors, rejected, bytesIn, bytesOut, sumNS int64
	cancelled, queueNS                                int64
	buckets                                           []int64
}

// WritePrometheus writes the server-side metrics in the Prometheus text
// format: requests by outcome, a service-time histogram, time queued for
// a worker and bytes, all labelled by endpoint and protocol.
func (s *Stats) WritePrometheus(w io.Writer) {
	rows := make([]promRow, 0, len(EndpointNames))
	s.mu.RLock()
	for _, name := range EndpointNames {
		e := s.eps[name]
		e.mu.Lock()
		rows = append(rows, promRow{
			name: name, proto: protocolOf(name),
			count: e.count, errors: e.errors, rejected: e.rejected, cancelled: e.cancelled,
			bytesIn: e.bytesIn, bytesOut: e.bytesOut, sumNS: e.sumNS, queueNS: e.queueNS,
			buckets: append([]int64(nil), e.buckets...),
		})
		e.mu.Unlock()
	}
	s.mu.RUnlock()

	fmt.Fprintln(w, "# HELP typhon_mock_requests_total Requests the mock server handled, by endpoint and outcome (rejected: turned away by the endpoint's capacity; cancelled: the client went away before the answer).")
	fmt.Fprintln(w, "# TYPE typhon_mock_requests_total counter")
	for _, r := range rows {
		fmt.Fprintf(w, "typhon_mock_requests_total{endpoint=%q,protocol=%q,outcome=\"ok\"} %d\n", r.name, r.proto, r.count-r.errors)
		fmt.Fprintf(w, "typhon_mock_requests_total{endpoint=%q,protocol=%q,outcome=\"error\"} %d\n", r.name, r.proto, r.errors-r.rejected-r.cancelled)
		fmt.Fprintf(w, "typhon_mock_requests_total{endpoint=%q,protocol=%q,outcome=\"rejected\"} %d\n", r.name, r.proto, r.rejected)
		fmt.Fprintf(w, "typhon_mock_requests_total{endpoint=%q,protocol=%q,outcome=\"cancelled\"} %d\n", r.name, r.proto, r.cancelled)
	}
	fmt.Fprintln(w, "# HELP typhon_mock_service_seconds Server-side service time of requests served (not rejected or cancelled): the handler's work, without time queued for a worker, to the response handed to the transport.")
	fmt.Fprintln(w, "# TYPE typhon_mock_service_seconds histogram")
	for _, r := range rows {
		var cum int64
		for i, b := range bucketBounds {
			cum += r.buckets[i]
			fmt.Fprintf(w, "typhon_mock_service_seconds_bucket{endpoint=%q,protocol=%q,le=%q} %d\n", r.name, r.proto, fmtFloat(b), cum)
		}
		fmt.Fprintf(w, "typhon_mock_service_seconds_bucket{endpoint=%q,protocol=%q,le=\"+Inf\"} %d\n", r.name, r.proto, r.count-r.rejected-r.cancelled)
		fmt.Fprintf(w, "typhon_mock_service_seconds_sum{endpoint=%q,protocol=%q} %s\n", r.name, r.proto, fmtFloat(float64(r.sumNS)/1e9))
		fmt.Fprintf(w, "typhon_mock_service_seconds_count{endpoint=%q,protocol=%q} %d\n", r.name, r.proto, r.count-r.rejected-r.cancelled)
	}
	fmt.Fprintln(w, "# HELP typhon_mock_queue_seconds_total Time requests spent waiting for a worker of the endpoint's capacity.")
	fmt.Fprintln(w, "# TYPE typhon_mock_queue_seconds_total counter")
	for _, r := range rows {
		fmt.Fprintf(w, "typhon_mock_queue_seconds_total{endpoint=%q,protocol=%q} %s\n", r.name, r.proto, fmtFloat(float64(r.queueNS)/1e9))
	}
	fmt.Fprintln(w, "# HELP typhon_mock_bytes_total Request (in) and response (out) payload bytes, by endpoint.")
	fmt.Fprintln(w, "# TYPE typhon_mock_bytes_total counter")
	for _, r := range rows {
		fmt.Fprintf(w, "typhon_mock_bytes_total{endpoint=%q,protocol=%q,direction=\"in\"} %d\n", r.name, r.proto, r.bytesIn)
		fmt.Fprintf(w, "typhon_mock_bytes_total{endpoint=%q,protocol=%q,direction=\"out\"} %d\n", r.name, r.proto, r.bytesOut)
	}
}

func protocolOf(ep string) string {
	for i := 0; i < len(ep); i++ {
		if ep[i] == '.' {
			return ep[:i]
		}
	}
	return ep
}
