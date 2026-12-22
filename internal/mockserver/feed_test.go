package mockserver

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream/rawstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// feed opens a Feed stream, sends req, and reads every frame.
func feed(t *testing.T, addr string, req string) (frames [][]byte, err error) {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, FeedMethod, grpc.CallContentSubtype(rawstream.CodecName))
	if err != nil {
		t.Fatal(err)
	}
	msg := []byte(req)
	if err := st.SendMsg(&msg); err != nil {
		t.Fatal(err)
	}
	_ = st.CloseSend()
	for {
		var b []byte
		if err := st.RecvMsg(&b); err != nil {
			if err == io.EOF {
				return frames, nil
			}
			return frames, err
		}
		frames = append(frames, b)
	}
}

// Feed sends the drawn number of frames of the drawn sizes; a request
// can ask for a count; every frame is one grpc.feed observation.
func TestFeedStreamsFrames(t *testing.T) {
	cfg := Config{
		GRPC: &GRPCConn{Feed: &Feed{
			Frames: Amount{Kind: "fixed", Fixed: 5},
			Size:   Amount{Kind: "uniform", Min: 40, Max: 400},
			Every:  Latency{Kind: "fixed", Fixed: Duration(time.Millisecond)},
		}},
		Endpoints: map[string]Endpoint{EPGRPCFeed: {Latency: fixedMS(1)}},
	}
	s := start(t, cfg)
	got, err := feed(t, s.GRPCAddr, "subscribe")
	if err != nil || len(got) != 5 {
		t.Fatalf("%d frames, %v", len(got), err)
	}
	var out int
	for _, f := range got {
		if len(f) < 40 || len(f) > 400 {
			t.Fatalf("frame of %d bytes", len(f))
		}
		out += len(f)
	}
	if got, err := feed(t, s.GRPCAddr, `{"frames": 3}`); err != nil || len(got) != 3 {
		t.Fatalf("asked 3: %d frames, %v", len(got), err)
	}
	snap := s.Snapshot()
	if *snap.Feeds != (FeedStats{Opened: 2, Completed: 2, Frames: 8}) {
		t.Fatalf("feeds %+v", *snap.Feeds)
	}
	ep := snap.Endpoints[EPGRPCFeed]
	if ep.Count != 8 || ep.Errors != 0 || ep.BytesIn != int64(len("subscribe")+len(`{"frames": 3}`)) {
		t.Fatalf("grpc.feed %+v", ep)
	}
	// The same seed draws the same sizes.
	s2 := start(t, cfg)
	again, _ := feed(t, s2.GRPCAddr, "subscribe")
	var out2 int
	for _, f := range again {
		out2 += len(f)
	}
	if out2 != out {
		t.Fatalf("seeded sizes differ: %d vs %d bytes", out, out2)
	}
}

// A scripted error ends the stream mid-way, and is counted as failed.
func TestFeedFailsMidStream(t *testing.T) {
	s := start(t, Config{
		GRPC:      &GRPCConn{Feed: &Feed{Frames: Amount{Kind: "fixed", Fixed: 50}, Size: Amount{Kind: "fixed", Fixed: 10}, Every: Latency{Kind: "fixed"}}},
		Endpoints: map[string]Endpoint{EPGRPCFeed: {Latency: fixedMS(0), Errors: []ErrorSpec{{Rate: 0.2, Kind: "reset"}}}},
	})
	got, err := feed(t, s.GRPCAddr, "x")
	if status.Code(err) != codes.Unavailable || len(got) >= 50 {
		t.Fatalf("%d frames, %v", len(got), err)
	}
	snap := s.Snapshot()
	if f := snap.Feeds; f.Failed != 1 || f.Frames != int64(len(got)) || f.Completed != 0 {
		t.Fatalf("feeds %+v", *f)
	}
	if ep := snap.Endpoints[EPGRPCFeed]; ep.Count != int64(len(got))+1 || ep.ErrorsByKind["reset"] != 1 {
		t.Fatalf("grpc.feed %+v", ep)
	}
}
