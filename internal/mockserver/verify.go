package mockserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"google.golang.org/protobuf/proto"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"

	"github.com/goccy/go-yaml"
)

// Mapping ties one mock endpoint to the plan steps whose requests it
// served, so a run's report can be checked against the server's truth.
type Mapping struct {
	Endpoint string `json:"endpoint" yaml:"endpoint"`
	// Steps are "<scenario>.<step>" names, as in summary.json's metric keys.
	Steps []string `json:"steps" yaml:"steps"`
	// PerOp is how many server requests one client op makes (a stream that
	// sends three frames is 3). Default 1. A step whose messages the run
	// counted (messages.<step>.sent) is compared on that count instead,
	// since a stream that ended early sent fewer.
	PerOp int `json:"perOp,omitempty" yaml:"perOp,omitempty"`
	// Latency false skips the latency comparison, for ops that are not one
	// server request (a stream of several frames).
	Latency *bool `json:"latency,omitempty" yaml:"latency,omitempty"`
	// Expected are the 4xx errorsByKind keys the steps accept
	// (expectStatus: [201, 401] makes status_401 one), which the server
	// counts as errors and the client does not: they are left out of the
	// server's errors. A 401 for a token that is missing or that the
	// server did not issue is never left out: only expiry is expected.
	Expected []string `json:"expected,omitempty" yaml:"expected,omitempty"`
}

// LoadMappings reads a YAML or JSON list of Mapping.
func LoadMappings(path string) ([]Mapping, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m []Mapping
	if err := yaml.UnmarshalWithOptions(raw, &m, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for i, x := range m {
		if x.Endpoint == "" || len(x.Steps) == 0 {
			return nil, fmt.Errorf("%s: entry %d needs endpoint and steps", path, i)
		}
		for _, k := range x.Expected {
			if !expectable(k) {
				return nil, fmt.Errorf("%s: entry %d (%s): %s", path, i, x.Endpoint, notExpectable(k))
			}
		}
	}
	return m, nil
}

// expectable reports whether k is a status_4xx key. A step can expect the
// answer to its own mistake or an expired token; a 5xx, a reset or a
// rejection is a failure the run must report.
func expectable(k string) bool {
	code, ok := strings.CutPrefix(k, "status_4")
	return ok && len(code) == 2 && strings.Trim(code, "0123456789") == ""
}

func notExpectable(k string) string {
	return fmt.Sprintf("expected %q: only 4xx statuses can be expected (status_401, status_404, ...)", k)
}

// leaveOut takes the errors of the expected kinds, each kind once, off
// row's server errors and says how many.
func (row *Row) leaveOut(srv EndpointSnapshot, expected []string) {
	var total, invalid int64
	var kinds []string
	for i, k := range expected {
		if slices.Contains(expected[:i], k) {
			continue
		}
		if !expectable(k) {
			row.Problems = append(row.Problems, notExpectable(k))
			continue
		}
		n := srv.ErrorsByKind[k]
		if k == statusKey(http.StatusUnauthorized) {
			invalid = srv.TokenInvalid
			n = max(n-invalid, 0)
		}
		total += n
		kinds = append(kinds, fmt.Sprintf("%s: %d", k, n))
	}
	row.ServerErrs -= total
	if len(kinds) > 0 && srv.Count > 0 {
		row.Note = joinNote(row.Note, fmt.Sprintf("%d expected errors left out (%s)", total, strings.Join(kinds, ", ")))
	}
	if invalid > 0 {
		row.Note = joinNote(row.Note, fmt.Sprintf("%d of the status_401 were for a missing or invalid token, not an expired one, and count as errors: check the plan's token capture", invalid))
	}
}

// clientMetric is the part of a summary.json metric the check reads.
type clientMetric struct {
	Count  int64   `json:"count"`
	Errors int64   `json:"errors"`
	MeanMS float64 `json:"mean_ms"`
	P50MS  float64 `json:"p50_ms"`
	P90MS  float64 `json:"p90_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// ClientSummary is the subset of summary.json (summary/v1) used here.
type ClientSummary struct {
	Metrics map[string]clientMetric `json:"metrics"`
	// Counters are the run's counters; the check reads a step's messages
	// and its requests cut off at the end.
	Counters map[string]uint64 `json:"counters"`
	// Histograms are the run's latency histograms by metric key, from the
	// evidence directory (LoadHistograms). With them an endpoint that
	// several steps call is compared on the merged histogram: the steps'
	// percentiles cannot be combined from the summary's figures.
	Histograms map[string]*hdr.Histogram `json:"-"`
}

// LoadHistograms reads, from the evidence directory beside summary.json,
// the latency histogram of every mapped step, and that of its
// unrecognised receives. A step without one is left
// out; Compare then checks only the mean of an endpoint several steps
// share (the one figure the summary lets it combine exactly), and does not
// compare latency on an endpoint with hung requests.
func (s *ClientSummary) LoadHistograms(evidenceDir string, maps []Mapping) error {
	for _, m := range maps {
		keys := make([]string, 0, 2*len(m.Steps))
		for _, step := range m.Steps {
			keys = append(keys, step+".latency_nano", record.UnrecognisedPrefix+step)
		}
		for _, key := range keys {
			raw, err := os.ReadFile(filepath.Join(evidenceDir, "histograms", key+".pb"))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			var msg evidencev1.Histogram
			if err := proto.Unmarshal(raw, &msg); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			h, err := iev.Decompress(msg.GetHdrCompressed())
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			if s.Histograms == nil {
				s.Histograms = map[string]*hdr.Histogram{}
			}
			s.Histograms[key] = h
		}
	}
	return nil
}

// merged is the steps' combined latency histogram, or nil unless every
// step has one.
func (s ClientSummary) merged(steps []string) *hdr.Histogram {
	return s.mergedSeries(steps, func(step string) string { return step + ".latency_nano" })
}

func (s ClientSummary) mergedSeries(steps []string, series func(step string) string) *hdr.Histogram {
	var out *hdr.Histogram
	for _, step := range steps {
		h := s.Histograms[series(step)]
		if h == nil {
			return nil
		}
		if out == nil {
			out = hdr.Import(h.Export())
			continue
		}
		out.Merge(h)
	}
	return out
}

// unrecognised are the steps' receives that failed after dropping messages
// they did not match, with no failOn to know a failure by: how many, the
// exact sum of their latencies, and those latencies' histogram, nil unless
// the evidence has it for all of them.
func (s ClientSummary) unrecognised(steps []string) (n, nanos int64, h *hdr.Histogram) {
	var with []string
	for _, step := range steps {
		if k := int64(s.Counters["messages."+step+".unrecognised"]); k > 0 {
			n += k
			nanos += int64(s.Counters["messages."+step+".unrecognised_nano"])
			with = append(with, step)
		}
	}
	if h = s.mergedSeries(with, func(step string) string { return record.UnrecognisedPrefix + step }); h != nil && h.TotalCount() != n {
		h = nil
	}
	return n, nanos, h
}

// ReadClientSummary reads a run's summary.json.
func ReadClientSummary(r io.Reader) (ClientSummary, error) {
	var s ClientSummary
	err := json.NewDecoder(r).Decode(&s)
	return s, err
}

// Tolerance bounds how far a client figure may sit from the server's.
type Tolerance struct {
	// OverheadMS is the most a client percentile may exceed the server's:
	// the network, the server's own HTTP or gRPC stack and the client.
	OverheadMS float64
	// TailOverheadMS, when set, replaces OverheadMS for p95 and p99, which
	// a few slow requests (a first connection, a pause on a busy machine)
	// move most.
	TailOverheadMS float64
	// UnderMS is how far a client percentile may fall below the server's:
	// the two histograms round each value to three significant digits.
	UnderMS float64
}

// DefaultTolerance suits a load generator and mock server on one machine
// or one Docker network.
var DefaultTolerance = Tolerance{OverheadMS: 5, UnderMS: 0.25}

// Row is one endpoint's comparison.
type Row struct {
	Endpoint    string
	Steps       []string
	ServerCount int64
	ClientCount int64 // client ops x PerOp
	ServerErrs  int64
	ClientErrs  int64
	Latency     bool
	// Server and client p50, p95, p99 and mean, in ms. With several steps
	// the client figures come from the steps' merged histogram; without
	// histograms only the mean (request-weighted) is exact, and only it is
	// checked (MeanOnly).
	Server, Client [4]float64
	MeanOnly       bool
	// Total is true when Server holds the server's total time (queue and
	// service) instead of its service time: the endpoint has a capacity
	// that made requests wait or turned them away.
	Total bool
	// Idle is true when neither side saw a request: the mapped steps
	// never ran, so there was nothing to compare.
	Idle bool
	// CountsOnly is true when the latency was to be compared and could not
	// be: the row vouches for its counts and errors alone.
	CountsOnly bool
	// Note says how the row was compared, when not in the plain way.
	Note     string
	Problems []string
}

// OK reports a row with no problems.
func (r Row) OK() bool { return len(r.Problems) == 0 }

// cutOffs are a step's requests that the run's end cut off, which the
// client cannot say the server got: uncounted ones are not in the client's
// counts, so the server may have that many more, and counted ones are (as
// errors), so the server may have that many fewer.
func (s ClientSummary) cutOffs(step string) (uncounted, counted int64) {
	return int64(s.Counters["cut_off."+step+".uncounted"]), int64(s.Counters["cut_off."+step+".counted"])
}

// Compare checks each mapping: request and error counts must match, but
// for the requests the run's end cut off (cutOffs) and messages written to
// a stream that ended before the server read them, and each client latency figure must be within tol of the server's: its
// service time, or, on an endpoint whose capacity made requests wait for
// a worker or turned them away, its total time (queue and service), which
// is what the client timed. Requests the two sides time differently with
// both right (a hang, an error frame the client waited past) are left out
// of both.
func Compare(sum ClientSummary, snap Snapshot, maps []Mapping, tol Tolerance) []Row {
	rows := make([]Row, 0, len(maps))
	for _, m := range maps {
		per := int64(max(m.PerOp, 1))
		row := Row{Endpoint: m.Endpoint, Steps: m.Steps, Latency: m.Latency == nil || *m.Latency}
		srv, ok := snap.Endpoints[m.Endpoint]
		row.ServerCount, row.ServerErrs = srv.Count, srv.Errors
		row.leaveOut(srv, m.Expected)
		row.Server = [4]float64{srv.P50MS, srv.P95MS, srv.P99MS, srv.MeanMS}
		// An endpoint with a capacity makes requests wait for a worker,
		// and the client times that wait too: it sees queue and service.
		// The server's total time (handler entry to response written,
		// over every request, rejected ones included) is then what the
		// client's latency is compared with, not the service time alone.
		total := srv.Queue.MaxMS > 0 || srv.Rejected > 0
		if total {
			row.Server = [4]float64{srv.Total.P50MS, srv.Total.P95MS, srv.Total.P99MS, srv.Total.MeanMS}
			row.Total = true
		}
		var weights float64
		// The server's count may be off the client's by the requests cut
		// off at the end: under of them fewer, over more.
		var under, over int64
		// unconfirmed are the messages the run wrote to a stream or
		// connection that ended without a reply to them.
		var unconfirmed int64
		// ran are the steps the run measured; the others never ran.
		var ran, missing []string
		for _, step := range m.Steps {
			uncounted, counted := sum.cutOffs(step)
			unconfirmed += int64(sum.Counters["messages."+step+".unconfirmed"])
			sent, exact := sum.Counters["messages."+step+".sent"]
			exact = exact && per > 1
			switch {
			case exact:
				// The messages of a cut stream are counted; only the
				// last one, on its way at the cut, is in doubt.
				under += uncounted + counted
				over += uncounted + counted
				row.ClientCount += int64(sent)
			default:
				under += counted * per
				over += uncounted * per
			}
			c, ok := sum.Metrics[step+".latency_nano"]
			if !ok {
				missing = append(missing, step)
				continue
			}
			ran = append(ran, step)
			if !exact {
				row.ClientCount += c.Count * per
			}
			row.ClientErrs += c.Errors * per
			w := float64(c.Count)
			weights += w
			for i, v := range [4]float64{c.P50MS, c.P95MS, c.P99MS, c.MeanMS} {
				row.Client[i] += v * w
			}
		}
		if weights > 0 {
			for i := range row.Client {
				row.Client[i] /= weights
			}
		}
		if len(ran) > 1 {
			if h := sum.merged(ran); h != nil {
				row.Client = figures(h)
			} else {
				row.MeanOnly = true
			}
		}
		// Typhon sends a request again only when it never reached the
		// server, so the server's counts must match the client's: a
		// request the server counted twice (a client resending after a
		// reset or hang) is a mismatch.
		// The exception is a request cut off at the end: it may or may
		// not have reached the server.
		if row.ClientCount == 0 && row.ServerCount == 0 {
			row.Idle = true
			row.Note = joinNote(row.Note, "not exercised: no requests on either side")
			rows = append(rows, row)
			continue
		}
		// Of the unconfirmed messages the server read the ones it recorded
		// as unanswered; the others are those it never read (or whose
		// answer the client gave up on). Only they can be missing here.
		// A server that does not say how many it read (another endpoint,
		// an older mock) leaves nothing to tell the two apart by, so
		// nothing is allowed for.
		var unread int64
		if srv.Unanswered != nil && (m.Endpoint == EPGRPCTalk || m.Endpoint == EPWSMessage) {
			unread = max(unconfirmed-*srv.Unanswered, 0)
		}
		cut := countRange{under: under + unread, over: over, unread: unread}
		counts := cut.check("requests", row.ClientCount, row.ServerCount)
		if counts != "" {
			if !ok {
				row.Problems = append(row.Problems, "the server recorded no requests")
			}
			for _, step := range missing {
				row.Problems = append(row.Problems, "no client metric for "+step)
			}
			row.Problems = append(row.Problems, counts)
		} else if len(missing) > 0 {
			row.Note = joinNote(row.Note, "no requests from "+strings.Join(missing, ", "))
		}
		errs, errsDiffer := "", false
		if m.PerOp <= 1 {
			if errs = cut.errors(row.ServerCount-row.ClientCount).check("errors", row.ClientErrs, row.ServerErrs); errs != "" {
				row.Problems = append(row.Problems, errs)
			}
			errsDiffer = row.ClientErrs != row.ServerErrs
		}
		if counts == "" && errs == "" && (row.ClientCount != row.ServerCount || errsDiffer) {
			row.Note = joinNote(row.Note, "the difference is within "+cut.String())
		}
		skip := false
		// latency lists the client figures out of tolerance.
		latency := func() (problems []string) {
			for i, name := range []string{"p50", "p95", "p99", "mean"} {
				if row.MeanOnly && name != "mean" {
					continue
				}
				d := row.Client[i] - row.Server[i]
				over := tol.OverheadMS
				if tol.TailOverheadMS > 0 && (name == "p95" || name == "p99") {
					over = tol.TailOverheadMS
				}
				if d > over || d < -tol.UnderMS {
					problems = append(problems, fmt.Sprintf("%s: client %.2f ms, server %.2f ms (%+.2f ms)", name, row.Client[i], row.Server[i], d))
				}
			}
			return problems
		}
		// waited are the client's receives that may have dropped an error
		// frame, not knowing it for the answer. Without one from the
		// server there is nothing they waited past: they are compared.
		frames := srv.ExceptErrorFrames
		var waited, waitedNanos int64
		var waits *hdr.Histogram
		if frames != nil {
			waited, waitedNanos, waits = sum.unrecognised(ran)
		}
		if row.Latency && total {
			// Rejected requests are in the total time as in the client's
			// latency: both timed their quick answers (or their wait up
			// to the queue timeout).
			note := fmt.Sprintf("compared on the server's total time, queue and service (queue mean %.2f ms, max %.2f ms)", srv.Queue.MeanMS, srv.Queue.MaxMS)
			if srv.Rejected > 0 && waited == 0 {
				note += fmt.Sprintf(", %d rejected requests included", srv.Rejected)
			}
			row.Note = joinNote(row.Note, note)
		}
		if hung := srv.ErrorsByKind["hang"]; row.Latency && !skip && hung > 0 {
			// A hang lasts until the client gives up or the server's hold
			// ends, whichever is first: the two sides time it differently.
			// The other requests are compared: the server's times without
			// the hung ones, and the client's without its slowest that
			// many (a hang outlasts every answered request on the client).
			h := sum.merged(ran)
			if m.PerOp <= 1 && srv.ExceptHung != nil && h != nil && h.TotalCount() > hung {
				row.MeanOnly = false
				t := srv.ExceptHung.Service
				if total {
					t = srv.ExceptHung.Total
				}
				row.Server = [4]float64{t.P50MS, t.P95MS, t.P99MS, t.MeanMS}
				drop := func(k int64) { row.Client = figures(withoutSlowest(h, k)) }
				// A hung request the run's end cut off, outside its
				// counts, is not in the client's histogram either:
				// dropping one for it would drop a real request. How
				// many of the extra requests hung is not recorded, so
				// each number up to theirs is tried.
				extra := min(max(row.ServerCount-row.ClientCount, 0), over, hung)
				dropped := hung
				for k := hung; k >= hung-extra; k-- {
					if drop(k); len(latency()) == 0 {
						dropped = k
						break
					}
				}
				drop(dropped)
				row.Note = joinNote(row.Note, fmt.Sprintf("compared without the %d requests that hung (the server's times without them, the client's without its %d slowest)", hung, dropped))
			} else {
				row.Note = joinNote(row.Note, fmt.Sprintf("latency not compared: %d requests hung, which the client timed to its own timeout and the server to its hold, and the client's histogram is not there to leave them out", hung))
				skip, row.CountsOnly = true, true
			}
		}
		if row.Latency && waited > 0 {
			// The server answered these in milliseconds and the client
			// waited on, each to its timeout or the session's end: both
			// are right about different spans. The rest is compared: the
			// client's times without exactly those receives, whose
			// latencies the run recorded apart, and the server's without
			// its error frames.
			left := min(waited, frames.ErrorFrames)
			how := fmt.Sprintf("%d of the %d error frames the server answered with matched neither match nor failOn, so the client waited on for a reply (give the step failOn to end it there)", left, frames.ErrorFrames)
			if waits != nil && waited > left {
				// More than the server's error frames account for, and
				// nothing says which: the longest stay in the comparison.
				waits = withoutSlowest(waits, waited-left)
			}
			// The client knew the other error frames for answers, so its
			// figures have them. The server's are taken with all of them
			// or none, whichever is nearer.
			if 2*left >= frames.ErrorFrames {
				t := frames.Service
				if total {
					t = frames.Total
				}
				row.Server = [4]float64{t.P50MS, t.P95MS, t.P99MS, t.MeanMS}
			}
			all := sum.merged(ran)
			rest := without(all, waits)
			switch {
			case rest != nil && rest.TotalCount() > 0:
				row.MeanOnly = false
				row.Client = figures(rest)
				row.Note = joinNote(row.Note, "compared without the error frames: "+how)
			case all == nil && waitedNanos > 0 && left == waited && weights > float64(waited):
				// summary.json has the sum of what to leave out, which is
				// enough for the mean alone.
				row.MeanOnly = true
				row.Client[3] = (row.Client[3]*weights - float64(waitedNanos)/1e6) / (weights - float64(waited))
				row.Note = joinNote(row.Note, "compared on the mean without the error frames: "+how)
			default:
				// A latency nobody checked must not read as verified.
				row.Problems = append(row.Problems, "latency not compared: "+how+", and the run's evidence does not say which latencies to leave out for them (keep the evidence directory beside summary.json)")
				skip = true
			}
		}
		if row.Latency && !skip && weights > 0 && ok {
			row.Problems = append(row.Problems, latency()...)
		}
		rows = append(rows, row)
	}
	return rows
}

// countRange is how far the server's count may be from the client's: at
// most under fewer, at most over more. unread of under are messages the
// client wrote to a stream or session that the server had ended or was
// ending, which it discards unread; the rest of the range is the requests
// cut off at the end.
type countRange struct{ under, over, unread int64 }

func (c countRange) String() string {
	var why []string
	if c.unread > 0 {
		why = append(why, fmt.Sprintf("the messages written to a stream that ended before the server is known to have read them (it may count up to %d fewer)", c.unread))
	}
	if cut := c.under - c.unread; cut+c.over > 0 {
		why = append(why, fmt.Sprintf("the requests cut off at the end, which the server may or may not have received (it may count %d fewer to %d more)", cut, c.over))
	}
	return strings.Join(why, " and ")
}

// errors is the range for the error counts, given that the server counted
// extra more requests than the client (negative: fewer). An unread message
// is an error to the client alone, as a counted cut-off request that did
// not reach the server is. Of the cut-off
// requests, u uncounted and c counted ones reached the server, out of U and
// C, so extra = u + c - C. The client has all C as errors, the server at
// most u + c of them: it can have at most u + c - C = extra more errors,
// and down to C fewer (none of them failed there). The unread messages
// excuse no more missing errors than there are missing requests: one the
// server counted, it read, and its error must be there too.
func (c countRange) errors(extra int64) countRange {
	unread := min(c.unread, max(-extra, 0))
	c.under += unread - c.unread
	c.unread = unread
	c.over = max(min(extra, c.over), -c.under)
	return c
}

// check is the problem with a pair of counts, or "" when they agree.
func (c countRange) check(what string, client, server int64) string {
	d := server - client
	if d >= -c.under && d <= c.over {
		return ""
	}
	p := fmt.Sprintf("%s: client %d, server %d", what, client, server)
	if c.under+c.over > 0 {
		p += ", outside what is explained by " + c.String()
	}
	return p
}

// figures are h's p50, p95, p99 and mean, in ms.
func figures(h *hdr.Histogram) [4]float64 {
	ms := func(ns float64) float64 { return ns / 1e6 }
	return [4]float64{
		ms(float64(h.ValueAtQuantile(50))), ms(float64(h.ValueAtQuantile(95))),
		ms(float64(h.ValueAtQuantile(99))), ms(h.Mean()),
	}
}

// withoutSlowest is h without its k largest values.
func withoutSlowest(h *hdr.Histogram, k int64) *hdr.Histogram {
	out := hdr.New(h.LowestTrackableValue(), h.HighestTrackableValue(), int(h.SignificantFigures()))
	keep := h.TotalCount() - k
	for _, b := range h.Distribution() {
		if keep <= 0 {
			break
		}
		if b.Count == 0 {
			continue
		}
		n := min(b.Count, keep)
		_ = out.RecordValues(b.To, n)
		keep -= n
	}
	return out
}

// without is h less the values of part, which must be some of h's; it is
// nil when they are not, or when either is missing.
func without(h, part *hdr.Histogram) *hdr.Histogram {
	if h == nil || part == nil || h.LowestTrackableValue() != part.LowestTrackableValue() ||
		h.HighestTrackableValue() != part.HighestTrackableValue() || h.SignificantFigures() != part.SignificantFigures() {
		return nil
	}
	out, take := h.Export(), part.Export()
	for i, n := range take.Counts {
		if out.Counts[i] -= n; out.Counts[i] < 0 {
			return nil
		}
	}
	return hdr.Import(out)
}

func joinNote(a, b string) string {
	if a == "" {
		return b
	}
	return a + "; " + b
}

// WriteRows prints the comparison as a table and returns the problem count.
func WriteRows(w io.Writer, rows []Row) int {
	fmt.Fprintf(w, "%-16s %9s %9s %7s  %-26s %-26s %s\n", "endpoint", "server n", "client n", "errors", "server p50/p95/p99 ms", "client p50/p95/p99 ms", "p95 gap")
	bad := 0
	for _, r := range rows {
		mark := "ok"
		if r.Idle {
			mark = "not exercised"
		}
		if r.CountsOnly {
			mark = "counts only"
		}
		if !r.OK() {
			mark = "MISMATCH"
			bad += len(r.Problems)
		}
		lat := func(v [4]float64) string { return fmt.Sprintf("%.2f / %.2f / %.2f", v[0], v[1], v[2]) }
		gap := "-"
		cl := "(not one request per op)"
		if r.Latency && r.MeanOnly {
			cl = fmt.Sprintf("mean %.2f (no histograms)", r.Client[3])
		} else if r.Latency {
			gap = fmt.Sprintf("%+.2f ms", r.Client[1]-r.Server[1])
			cl = lat(r.Client)
		}
		fmt.Fprintf(w, "%-16s %9d %9d %3d/%-3d  %-26s %-26s %-10s %s\n", r.Endpoint, r.ServerCount, r.ClientCount, r.ServerErrs, r.ClientErrs, lat(r.Server), cl, gap, mark)
		if r.Note != "" {
			fmt.Fprintf(w, "    %s\n", r.Note)
		}
		for _, p := range r.Problems {
			fmt.Fprintf(w, "    %s\n", p)
		}
	}
	return bad
}

// FetchSnapshot reads a mock server's /mock/stats.
func FetchSnapshot(ctx context.Context, url string) (Snapshot, error) {
	var snap Snapshot
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return snap, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return snap, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return snap, fmt.Errorf("%s: HTTP %d", url, res.StatusCode)
	}
	// Bound the read: a wrong --stats URL could stream without end.
	return snap, json.NewDecoder(io.LimitReader(res.Body, maxSnapshotBytes)).Decode(&snap)
}

// maxSnapshotBytes bounds the /mock/stats body FetchSnapshot reads.
const maxSnapshotBytes = 64 << 20
