// Command prepsidecar is a test sidecar that reports the Prepare config and
// the sessions it has seen, and exits on request, so tests can check that a
// restarted sidecar gets its Prepare and sessions back.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"sync"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"google.golang.org/grpc"
)

type server struct {
	adapterv1.UnimplementedAdapterServiceServer
	mu       sync.Mutex
	mode     string
	sessions map[string]bool
}

func (s *server) Describe(context.Context, *adapterv1.DescribeRequest) (*adapterv1.DescribeResponse, error) {
	return &adapterv1.DescribeResponse{Adapter: &adapterv1.AdapterDescriptor{Name: "prep", ContractVersion: "1.0.0", Kinds: []*adapterv1.OperationKind{
		{Name: "state", InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_CALL}, {Name: "crash", InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_CALL},
	}}}, nil
}

func (s *server) Prepare(_ context.Context, req *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	s.mu.Lock()
	s.mode = req.GetConfig()["mode"]
	s.mu.Unlock()
	return &adapterv1.PrepareResponse{}, nil
}

func (s *server) ManageSessions(stream grpc.BidiStreamingServer[adapterv1.ManageSessionsRequest, adapterv1.ManageSessionsResponse]) error {
	for {
		cmd, err := stream.Recv()
		if err != nil {
			return nil
		}
		if o := cmd.GetOpen(); o != nil {
			s.mu.Lock()
			s.sessions[o.GetSessionKey()] = true
			s.mu.Unlock()
			_ = stream.Send(&adapterv1.ManageSessionsResponse{Event: &adapterv1.ManageSessionsResponse_Ready{Ready: &adapterv1.SessionReady{SessionKey: o.GetSessionKey()}}})
		}
		if c := cmd.GetClose(); c != nil {
			s.mu.Lock()
			delete(s.sessions, c.GetSessionKey())
			s.mu.Unlock()
			return nil
		}
	}
}

func (s *server) Execute(stream grpc.BidiStreamingServer[adapterv1.ExecuteRequest, adapterv1.ExecuteResponse]) error {
	for {
		fr, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		op := fr.GetOperation()
		if op == nil {
			continue
		}
		if op.GetKind() == "crash" {
			fmt.Fprintln(os.Stderr, "boom: crash requested")
			os.Exit(3)
		}
		s.mu.Lock()
		capt, _ := json.Marshal(map[string]any{"mode": s.mode, "sessions": len(s.sessions)})
		s.mu.Unlock()
		if err := stream.Send(&adapterv1.ExecuteResponse{Frame: &adapterv1.ExecuteResponse_Outcome{Outcome: &adapterv1.Outcome{
			OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, CapturesJson: capt,
		}}}); err != nil {
			return err
		}
	}
}

func (s *server) Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	return &adapterv1.ShutdownResponse{}, nil
}

func main() {
	sock := flag.String("socket", "", "socket")
	flag.Parse()
	_ = os.Remove(*sock)
	lis, err := net.Listen("unix", *sock)
	if err != nil {
		panic(err)
	}
	g := grpc.NewServer()
	adapterv1.RegisterAdapterServiceServer(g, &server{sessions: map[string]bool{}})
	_ = g.Serve(lis)
}
