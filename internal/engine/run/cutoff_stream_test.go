package run

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream/rawstream"
)

// A stream the run's end cuts keeps the messages and bytes it exchanged
// up to the cut, whether it is counted as a cut_off error or apart.
func TestCutOffStreamKeepsItsTraffic(t *testing.T) {
	const frames = 7
	desc := rawstream.EchoServiceDesc
	desc.Streams = []grpc.StreamDesc{{StreamName: "Talk", ServerStreams: true, ClientStreams: true,
		Handler: func(_ any, s grpc.ServerStream) error {
			var req []byte
			if err := s.RecvMsg(&req); err != nil {
				return err
			}
			for range frames {
				b := []byte("0123456789")
				if err := s.SendMsg(&b); err != nil {
					return err
				}
			}
			<-s.Context().Done()
			return s.Context().Err()
		}}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	gs.RegisterService(&desc, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	for _, tc := range []struct {
		name  string
		grace time.Duration
		key   string
	}{{"counted as cut_off", 200 * time.Millisecond, "cut_off.s.feed.counted"}, {"counted apart", -1, "cut_off.s.feed.uncounted"}} {
		t.Run(tc.name, func(t *testing.T) {
			plan := compileYAML(t, "name: cut\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
				"  - name: s\n    workload: vus:3\n    steps:\n"+
				"      - {name: feed, op: grpcstream, kind: bidi, timeout: 30s, payload: {target: '"+lis.Addr().String()+"', mode: server, messages: [q]}}\n")
			sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, GracefulStop: tc.grace})
			if err != nil {
				t.Fatal(err)
			}
			c := sum.Counters
			if c[tc.key] != 3 {
				t.Fatalf("%s %d, want 3 (cut_off %d, uncounted %d)", tc.key, c[tc.key], c["ops.failed.cut_off"], c[CutOffEdgeKey])
			}
			for k, want := range map[string]uint64{"messages.s.feed.sent": 3, "messages.s.feed.received": 3 * frames, MessagesSentKey: 3, MessagesReceivedKey: 3 * frames} {
				if c[k] != want {
					t.Errorf("%s %d, want %d", k, c[k], want)
				}
			}
			if c["bytes.received"] < 3*frames*10 || c["bytes.s.received"] != c["bytes.received"] || c["bytes.sent"] == 0 {
				t.Errorf("bytes received %d (scenario %d), sent %d", c["bytes.received"], c["bytes.s.received"], c["bytes.sent"])
			}
		})
	}
}
