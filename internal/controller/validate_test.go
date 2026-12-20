package controller

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"sort"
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
// one is InvalidArgument and names the rule, and counts as a refused
// admission with reason "invalid", as the handler counts it; the handler,
// called directly, still refuses the same request with InvalidArgument.
func TestRunAdminValidatesRequests(t *testing.T) {
	th := newTestHost(t, nil)
	ctx, admin := th.admin(t)
	cases := map[string]func(*workerv1.CreateRunRequest){
		"no workers":      func(r *workerv1.CreateRunRequest) { r.WorkerCount = 0 },
		"lost share 1":    func(r *workerv1.CreateRunRequest) { r.MaxLostShare = 1 },
		"negative share":  func(r *workerv1.CreateRunRequest) { r.MaxLostShare = -0.1 },
		"team characters": func(r *workerv1.CreateRunRequest) { r.Team = "pay ments" },
		"team length":     func(r *workerv1.CreateRunRequest) { r.Team = strings.Repeat("a", 65) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			req := queueReq("alpha", "", 1)
			mutate(req)
			before := refusedInvalid(th.h)
			_, err := admin.CreateRun(ctx, req)
			if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "validation error") {
				t.Fatalf("through the interceptor: %v, want a validation error", err)
			}
			if got := refusedInvalid(th.h); got != before+1 {
				t.Fatalf("refused{reason=invalid} went from %d to %d over the wire, want one more", before, got)
			}
			if _, err := th.h.CreateRun(req); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatalf("the handler: %v, want InvalidArgument", err)
			}
		})
	}
	// The counter is the one /metrics serves.
	rec := httptest.NewRecorder()
	th.h.serveMetrics(rec, nil)
	want := fmt.Sprintf(`typhon_serve_runs_refused_total{reason="invalid"} %d`, 2*len(cases))
	if !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("metrics lack %s:\n%s", want, rec.Body.String())
	}
	// A valid request is not touched, and other procedures count nothing.
	if _, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{PageSize: -1}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("page_size -1: %v", err)
	}
	if got := refusedInvalid(th.h); got != uint64(2*len(cases)) {
		t.Fatalf("a ListRuns refusal counted as a refused admission: %d", got)
	}
	if _, err := admin.CreateRun(ctx, queueReq("alpha", "pay.ments-1", 1)); err != nil {
		t.Fatalf("valid request: %v", err)
	}
}

func refusedInvalid(h *Host) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.refused["invalid"]
}

// An empty plan file path is the handler's to refuse: it counts as a
// refused plan, not as an invalid request.
func TestCreateRunEmptyPathIsAPlanRefusal(t *testing.T) {
	th := newTestHost(t, nil)
	ctx, admin := th.admin(t)
	req := queueReq("alpha", "", 1)
	req.Files[0].Path = ""
	if _, err := admin.CreateRun(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("empty path: %v, want InvalidArgument", err)
	}
	th.h.mu.Lock()
	plan, invalid := th.h.refused["plan"], th.h.refused["invalid"]
	th.h.mu.Unlock()
	if plan != 1 || invalid != 0 {
		t.Fatalf("refused plan %d invalid %d, want 1 and 0", plan, invalid)
	}
}

// fakeStream hands out its messages in order, then io.EOF.
type fakeStream struct {
	connect.ServerStream
	msgs []proto.Message
}

func (f *fakeStream) Receive(msg any) error {
	if len(f.msgs) == 0 {
		return io.EOF
	}
	proto.Merge(msg.(proto.Message), f.msgs[0])
	f.msgs = f.msgs[1:]
	return nil
}

// On a stream every received message is validated, not only the first:
// the handler sees the good messages and the bad one ends the call with
// InvalidArgument, and onInvalid hears of it with the procedure.
func TestValidateEachStreamMessage(t *testing.T) {
	stream := &fakeStream{msgs: []proto.Message{
		&workerv1.CreateRunRequest{WorkerCount: 1},
		&workerv1.CreateRunRequest{WorkerCount: 0},
		&workerv1.CreateRunRequest{WorkerCount: 1},
	}}
	got := 0
	var heard []string
	handler := validateRequests(func(p string) { heard = append(heard, p) })(func(_ context.Context, _ connect.Spec, s connect.ServerStream) error {
		for {
			var m workerv1.CreateRunRequest
			if err := s.Receive(&m); err != nil {
				return err
			}
			got++
		}
	})
	err := handler(t.Context(), connect.Spec{Procedure: "/p"}, stream)
	if connect.CodeOf(err) != connect.CodeInvalidArgument || got != 1 {
		t.Fatalf("err %v after %d messages, want InvalidArgument after 1", err, got)
	}
	if errors.Is(err, io.EOF) {
		t.Fatal("the bad message was let through")
	}
	if len(heard) != 1 || heard[0] != "/p" {
		t.Fatalf("onInvalid heard %v, want [/p]", heard)
	}
}

// An upload whose stream fails with a coded error (the validator's
// InvalidArgument, a transport limit) ends with that code, not with a
// retryable Unavailable; an uncoded receive error is Unavailable.
func TestUploadKeepsReceiveErrorCodes(t *testing.T) {
	first := func() *workerv1.UploadEvidenceRequest {
		data := []byte("chunk")
		sum := sha256.Sum256(data)
		return &workerv1.UploadEvidenceRequest{TotalSize: 100, Data: data, DataSha256: sum[:]}
	}
	for name, tc := range map[string]struct {
		err  error
		want connect.Code
	}{
		"connect":  {connect.NewError(connect.CodeInvalidArgument, "validation error"), connect.CodeInvalidArgument},
		"grpc":     {status.Error(codes.ResourceExhausted, "too big"), connect.CodeResourceExhausted},
		"uncoded":  {errors.New("connection reset"), connect.CodeUnavailable},
		"canceled": {connect.NewError(connect.CodeCanceled, "gone"), connect.CodeCanceled},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := receiveChunks(first(), func() (*workerv1.UploadEvidenceRequest, error) { return nil, tc.err }, 100, func([]byte) error { return nil })
			if got := connect.CodeOf(toConnect(err)); got != tc.want {
				t.Fatalf("code %v (%v), want %v", got, err, tc.want)
			}
		})
	}
}

// ImportEvidence has no schema rules: a request the handler answers
// in-band, such as one with a stale fencing token, gets its receipt over
// the wire whatever its URI and digest look like; with a live token the
// handler itself refuses an empty URI or a short digest.
func TestImportEvidenceAnswersInBand(t *testing.T) {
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
	for name, req := range map[string]*workerv1.ImportEvidenceRequest{
		"empty uri":    {RunId: "demo", WorkerId: "w", BundleSha256: make([]byte, sha256.Size)},
		"short digest": {RunId: "demo", WorkerId: "w", BundleUri: "file://" + shared + "/b.zip", BundleSha256: []byte{1}},
	} {
		t.Run(name, func(t *testing.T) {
			stale := proto.CloneOf(req)
			stale.FencingToken = reg.GetFencingToken() + 100
			res, err := client.ImportEvidence(auth, stale)
			if err != nil || res.GetReceipt().GetAccepted() || res.GetReceipt().GetRejectionReason() == "" {
				t.Fatalf("stale token over the wire: %v %v, want an in-band refusal", res, err)
			}
			live := proto.CloneOf(req)
			live.FencingToken = reg.GetFencingToken()
			if _, err := client.ImportEvidence(auth, live); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("live token over the wire: %v, want the handler's InvalidArgument", err)
			}
		})
	}
}

// ListRuns pages over a stable order (newest create_time first, then run
// id): every run once, page_size at a time, until next_page_token is
// empty. A run created between pages sorts before the token's key and
// does not shift the rest. A page_size over 1000 is coerced, not refused;
// a bad token is InvalidArgument.
func TestListRunsPages(t *testing.T) {
	th := newTestHost(t, nil)
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		mustCreate(t, th.h, queueReq(name, "", 1))
	}
	runs := th.h.list()
	sort.Slice(runs, func(i, j int) bool { return keyOf(runs[i]).before(keyOf(runs[j])) })
	var want []string
	for _, r := range runs {
		want = append(want, r.id)
	}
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
		if pages == 1 {
			// A newer run arrives between pages.
			time.Sleep(2 * time.Millisecond)
			mustCreate(t, th.h, queueReq("f", "", 1))
		}
		if token = res.GetNextPageToken(); token == "" {
			break
		}
	}
	if pages != 3 || len(got) != len(want) {
		t.Fatalf("%d pages, %d runs %v, want 3 pages of %v", pages, len(got), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("paged %v, want %v", got, want)
		}
	}
	// The default page holds them all (the new one first) and has no next
	// page; a page_size over the maximum is coerced to it.
	for _, size := range []int32{0, maxListRunsPageSize + 1} {
		res, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{PageSize: size})
		if err != nil || len(res.GetRuns()) != len(want)+1 || res.GetNextPageToken() != "" || res.GetRuns()[0].GetRunId() != "f" {
			t.Fatalf("page_size %d: %v %v", size, res, err)
		}
	}
	for _, tok := range []string{"not a token", base64.RawURLEncoding.EncodeToString([]byte("17")), base64.RawURLEncoding.EncodeToString([]byte("r1.x.a"))} {
		if _, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{PageToken: tok}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("bad token %q: %v", tok, err)
		}
	}
}
