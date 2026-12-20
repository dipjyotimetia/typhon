package controller

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Each protovalidate rule of typhon.worker.v1 restates a refusal the
// handler makes itself. Through RunAdminService, a request that breaks
// one is InvalidArgument and names the rule; the handler, called
// directly, still refuses the same request with InvalidArgument.
func TestRunAdminValidatesRequests(t *testing.T) {
	th := newTestHost(t, nil)
	ctx, admin := th.admin(t)
	for name, mutate := range map[string]func(*workerv1.CreateRunRequest){
		"no workers":      func(r *workerv1.CreateRunRequest) { r.WorkerCount = 0 },
		"lost share 1":    func(r *workerv1.CreateRunRequest) { r.MaxLostShare = 1 },
		"negative share":  func(r *workerv1.CreateRunRequest) { r.MaxLostShare = -0.1 },
		"team characters": func(r *workerv1.CreateRunRequest) { r.Team = "pay ments" },
		"team length":     func(r *workerv1.CreateRunRequest) { r.Team = strings.Repeat("a", 65) },
		"empty path":      func(r *workerv1.CreateRunRequest) { r.Files[0].Path = "" },
	} {
		t.Run(name, func(t *testing.T) {
			req := queueReq("alpha", "", 1)
			mutate(req)
			_, err := admin.CreateRun(ctx, req)
			if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "validation error") {
				t.Fatalf("through the interceptor: %v, want a validation error", err)
			}
			if _, err := th.h.CreateRun(req); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatalf("the handler: %v, want InvalidArgument", err)
			}
		})
	}
	for _, size := range []int32{-1, maxListRunsPageSize + 1} {
		_, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{PageSize: size})
		if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "validation error") {
			t.Fatalf("page_size %d through the interceptor: %v", size, err)
		}
		if _, err := th.h.listRunsPage(&workerv1.ListRunsRequest{PageSize: size}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("page_size %d in the handler: %v", size, err)
		}
	}
	// A valid request is not touched.
	if _, err := admin.CreateRun(ctx, queueReq("alpha", "pay.ments-1", 1)); err != nil {
		t.Fatalf("valid request: %v", err)
	}
}

// fakeStream hands out its messages in order, then io.EOF.
type fakeStream struct {
	connect.ServerStream
	msgs []*workerv1.UploadEvidenceRequest
}

func (f *fakeStream) Receive(msg any) error {
	if len(f.msgs) == 0 {
		return io.EOF
	}
	proto.Merge(msg.(*workerv1.UploadEvidenceRequest), f.msgs[0])
	f.msgs = f.msgs[1:]
	return nil
}

// On a stream every received message is validated, not only the first:
// the handler sees the good messages and the bad one ends the call with
// InvalidArgument.
func TestValidateEachStreamMessage(t *testing.T) {
	stream := &fakeStream{msgs: []*workerv1.UploadEvidenceRequest{
		{Data: []byte("ok")},
		{Data: make([]byte, uploadChunkBytes+1)},
		{Data: []byte("never read")},
	}}
	got := 0
	handler := validateRequests()(func(_ context.Context, _ connect.Spec, s connect.ServerStream) error {
		for {
			var m workerv1.UploadEvidenceRequest
			if err := s.Receive(&m); err != nil {
				return err
			}
			got++
		}
	})
	err := handler(t.Context(), connect.Spec{}, stream)
	if connect.CodeOf(err) != connect.CodeInvalidArgument || got != 1 {
		t.Fatalf("err %v after %d messages, want InvalidArgument after 1", err, got)
	}
	if errors.Is(err, io.EOF) {
		t.Fatal("the bad message was let through")
	}
}

// ImportEvidence's rules hold over the wire (gRPC through the Connect
// handler): an empty URI or a digest that is not 32 bytes is
// InvalidArgument, as the handler answers them once the lease is checked.
func TestImportEvidenceValidates(t *testing.T) {
	shared := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: -1, SharedUploadDir: shared})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	client := bufClient(t, m)
	auth := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "w"))
	reg, err := client.RegisterWorker(auth, &workerv1.RegisterWorkerRequest{RunId: "demo", WorkerInstanceId: "w", PlanContentDigest: sum[:]})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	ctx := incomingAuth(IssueToken(testSecret, RoleWorker, "w"))
	for name, req := range map[string]*workerv1.ImportEvidenceRequest{
		"empty uri":    {RunId: "demo", WorkerId: "w", FencingToken: reg.GetFencingToken(), BundleSha256: make([]byte, sha256.Size)},
		"short digest": {RunId: "demo", WorkerId: "w", FencingToken: reg.GetFencingToken(), BundleUri: "file://" + shared + "/b.zip", BundleSha256: []byte{1}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := client.ImportEvidence(auth, req)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "validation error") {
				t.Fatalf("over the wire: %v, want a validation error", err)
			}
			if _, err := m.ImportEvidence(ctx, req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("the handler: %v, want InvalidArgument", err)
			}
		})
	}
}

// ListRuns pages over the Host's order: every run once, page_size at a
// time, until next_page_token is empty; a bad token is InvalidArgument.
func TestListRunsPages(t *testing.T) {
	th := newTestHost(t, nil)
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		mustCreate(t, th.h, queueReq(name, "", 1))
	}
	want := th.h.listRuns().GetRuns()
	ctx, admin := th.admin(t)
	var got []string
	pages := 0
	token := ""
	for {
		res, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{PageSize: 2, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if len(res.GetRuns()) > 2 {
			t.Fatalf("page of %d runs, want at most 2", len(res.GetRuns()))
		}
		for _, r := range res.GetRuns() {
			got = append(got, r.GetRunId())
		}
		if token = res.GetNextPageToken(); token == "" {
			break
		}
	}
	if pages != 3 || len(got) != len(want) {
		t.Fatalf("%d pages, %d runs %v, want 3 pages of %d runs", pages, len(got), got, len(want))
	}
	for i, r := range want {
		if got[i] != r.GetRunId() {
			t.Fatalf("run %d is %s, want %s (the Host's order)", i, got[i], r.GetRunId())
		}
	}
	// The default page holds them all and has no next page.
	if res, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{}); err != nil || len(res.GetRuns()) != len(want) || res.GetNextPageToken() != "" {
		t.Fatalf("default page: %v %v", res, err)
	}
	if _, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{PageToken: "not a token"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("bad token: %v", err)
	}
}
