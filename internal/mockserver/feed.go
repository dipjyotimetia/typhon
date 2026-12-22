package mockserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// FeedMethod is the server-streaming method beside Talk, on the raw codec:
// a grpcstream step with mode: server calls it.
const FeedMethod = "/typhon.stream.v1.EchoService/Feed"

// maxFeedFrames caps the frames one stream sends.
const maxFeedFrames = 100_000

// Amount is a distribution of plain numbers (frames, bytes): fixed,
// uniform (min..max) or lognormal (median and p99; max caps the draw,
// default 20 x p99).
type Amount struct {
	Kind   string  `json:"kind" yaml:"kind"`
	Fixed  float64 `json:"fixed,omitempty" yaml:"fixed,omitempty"`
	Min    float64 `json:"min,omitempty" yaml:"min,omitempty"`
	Max    float64 `json:"max,omitempty" yaml:"max,omitempty"`
	Median float64 `json:"median,omitempty" yaml:"median,omitempty"`
	P99    float64 `json:"p99,omitempty" yaml:"p99,omitempty"`
}

// latency is the amount as a Latency in nanosecond units, to share its
// validation and draws.
func (a Amount) latency() Latency {
	return Latency{Kind: a.Kind, Fixed: Duration(a.Fixed), Min: Duration(a.Min), Max: Duration(a.Max), Median: Duration(a.Median), P99: Duration(a.P99)}
}

func (a Amount) validate(limit float64) error {
	if a.Kind == "mixture" {
		return errors.New("kind must be fixed, uniform or lognormal")
	}
	for _, v := range []float64{a.Fixed, a.Min, a.Max, a.Median, a.P99} {
		if !(v >= 0 && v <= limit) {
			return fmt.Errorf("values must be within 0..%g", limit)
		}
	}
	return a.latency().validate()
}

// Feed is the gRPC server-streaming feed: per stream a drawn number of
// frames, each of a drawn size, spaced by a drawn gap.
type Feed struct {
	Frames Amount  `json:"frames" yaml:"frames"`
	Size   Amount  `json:"size" yaml:"size"`
	Every  Latency `json:"every" yaml:"every"`
}

func (f *Feed) validate() error {
	if f == nil {
		return nil
	}
	if err := f.Frames.validate(maxFeedFrames); err != nil {
		return fmt.Errorf("feed.frames: %w", err)
	}
	if err := f.Size.validate(4 << 20); err != nil {
		return fmt.Errorf("feed.size: %w", err)
	}
	if f.Size.latency().upper() > 4<<20 {
		return errors.New("feed.size: draws must stay within 4 MiB (set max)")
	}
	if err := f.Every.validate(); err != nil {
		return fmt.Errorf("feed.every: %w", err)
	}
	return nil
}

// defaultFeed is the feed without a config: 10 frames of 256 bytes, back
// to back.
var defaultFeed = Feed{Frames: Amount{Kind: "fixed", Fixed: 10}, Size: Amount{Kind: "fixed", Fixed: 256}, Every: Latency{Kind: "fixed"}}

// FeedStats are the Feed streams since the reset: opened, ended after
// every frame, ended by the client, ended by a scripted error or a
// rejection, and the frames sent.
type FeedStats struct {
	Opened    int64 `json:"opened"`
	Completed int64 `json:"completed"`
	Cancelled int64 `json:"cancelled"`
	Failed    int64 `json:"failed"`
	Frames    int64 `json:"frames"`
}

type feedState struct {
	cfg                                           Feed
	frames, size, every                           *stream
	opened, completed, cancelled, failed, sentAll atomic.Int64
}

func newFeedState(c *GRPCConn, seed uint64) *feedState {
	f := defaultFeed
	if c != nil && c.Feed != nil {
		f = *c.Feed
	}
	mk := func(name string) *stream {
		return &stream{rng: rand.New(rand.NewPCG(streamSeed(seed, EPGRPCFeed+"#"+name)))}
	}
	return &feedState{cfg: f, frames: mk("frames"), size: mk("size"), every: mk("every")}
}

func (f *feedState) draw(st *stream, l Latency) time.Duration {
	st.mu.Lock()
	defer st.mu.Unlock()
	return l.draw(st.rng)
}

func (f *feedState) snapshot() *FeedStats {
	return &FeedStats{Opened: f.opened.Load(), Completed: f.completed.Load(), Cancelled: f.cancelled.Load(), Failed: f.failed.Load(), Frames: f.sentAll.Load()}
}

func (f *feedState) reset() {
	for _, c := range []*atomic.Int64{&f.opened, &f.completed, &f.cancelled, &f.failed, &f.sentAll} {
		c.Store(0)
	}
}

// feedFrame is frame seq of n bytes: {"seq":N,"pad":"..."} when n leaves
// room, else filler.
func feedFrame(seq, n int) []byte {
	b := make([]byte, 0, n)
	b = append(b, `{"seq":`...)
	b = strconv.AppendInt(b, int64(seq), 10)
	b = append(b, `,"pad":"`...)
	if len(b)+2 > n {
		b = b[:0]
		for len(b) < n {
			b = append(b, 'x')
		}
		return b
	}
	for len(b) < n-2 {
		b = append(b, 'x')
	}
	return append(b, `"}`...)
}

// feedStream is Feed's handler: it reads one request frame (optional JSON
// {"frames": N} overrides the drawn count), then sends the frames, each
// after the gap and its own service time (endpoint grpc.feed: capacity,
// pauses and errors apply per frame).
func (s *Server) feedStream(_ any, st grpc.ServerStream) error {
	f := s.feeds
	entry := time.Now()
	var req []byte
	if err := st.RecvMsg(&req); err != nil && err != io.EOF {
		return err
	}
	f.opened.Add(1)
	n := int(f.draw(f.frames, f.cfg.Frames.latency()))
	var ask struct {
		Frames int `json:"frames"`
	}
	if len(req) > 0 && req[0] == '{' && json.Unmarshal(req, &ask) == nil && ask.Frames > 0 {
		n = min(ask.Frames, maxFeedFrames)
	}
	n = min(max(n, 1), maxFeedFrames)
	ctx := st.Context()
	in := len(req)
	for i := range n {
		if i > 0 {
			if err := sleep(ctx, f.draw(f.every, f.cfg.Every)); err != nil {
				f.cancelled.Add(1)
				return status.FromContextError(err).Err()
			}
		}
		start := time.Now()
		if i == 0 {
			start = entry
		}
		o, err := s.work(ctx, EPGRPCFeed)
		if rejected(err) {
			s.stats.Observe(EPGRPCFeed, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Rejected: true, Kind: "rejected", In: in})
			f.failed.Add(1)
			return status.Error(codes.ResourceExhausted, "over capacity")
		}
		if err != nil {
			s.cancelled(EPGRPCFeed, start, start, o.queued, in)
			f.cancelled.Add(1)
			return status.FromContextError(err).Err()
		}
		if o.fail != nil {
			s.stats.Observe(EPGRPCFeed, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Failed: true, Kind: o.fail.key, Stall: o.stall, In: in})
			if o.fail.kind == "hang" && ctx.Err() != nil {
				f.cancelled.Add(1)
			} else {
				f.failed.Add(1)
			}
			return grpcFailure(ctx, o.fail)
		}
		frame := feedFrame(i, max(int(f.draw(f.size, f.cfg.Size.latency())), 1))
		service := time.Since(start) - o.queued
		if err := st.SendMsg(&frame); err != nil {
			s.cancelled(EPGRPCFeed, start, start, o.queued, in)
			f.cancelled.Add(1)
			return err
		}
		f.sentAll.Add(1)
		s.stats.Observe(EPGRPCFeed, Observation{Service: service, Queue: o.queued, Total: time.Since(start), Stall: o.stall, In: in, Out: len(frame)})
		in = 0
	}
	f.completed.Add(1)
	return nil
}
