package cli

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// failingListener accepts nothing: its first Accept fails for good, which
// makes http.Server.Serve return at once.
type failingListener struct{ net.Listener }

func (l failingListener) Accept() (net.Conn, error) {
	return nil, errors.New("injected accept failure")
}

// The controller serves and runs the lifecycle under one cancel scope: a
// server that dies at once must end `controller --auto` at once with a
// tool error, not after the register timeout runs out with no worker able
// to reach it.
func TestControllerEndsWhenServeFails(t *testing.T) {
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	old := listenTCP
	listenTCP = func(network, addr string) (net.Listener, error) {
		lis, err := net.Listen(network, addr)
		if err != nil {
			return nil, err
		}
		return failingListener{lis}, nil
	}
	defer func() { listenTCP = old }()
	done := make(chan int, 1)
	go func() {
		done <- Execute([]string{"controller", "--auto", "--listen", "127.0.0.1:0",
			"--secret", "serve-fails-test-secret-0123456789abcdef", "--evidence-dir", t.TempDir(),
			"--register-timeout", "2m", filepath.Join(dir, "scenario.yaml")})
	}()
	select {
	case code := <-done:
		if code != 3 {
			t.Fatalf("exit %d, want 3 (tool error)", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("controller still waiting for workers after its server failed")
	}
}

// submit --wait-admitted blocks while the run is queued and exits 0 once
// it is admitted, or 3 when it leaves the queue unadmitted; --no-queue
// refuses a run that does not fit now.
func TestSubmitQueueFlags(t *testing.T) {
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	const secret = "submit-queue-test-secret-0123456789abcdef"
	host, err := controller.NewHost(controller.HostOptions{
		Secret: secret, Dir: t.TempDir(), Compile: compileHostedPlan,
		MaxRuns: 1, MaxQueued: 2, Poll: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = host.Serve(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		_ = host.Shutdown(ctx)
	})
	admin := controller.IssueToken(secret, controller.RoleOperator, "admin")
	base := []string{"--controller", lis.Addr().String(), "--token", admin}
	scenario := filepath.Join(dir, "scenario.yaml")
	submitArgs := func(extra ...string) []string {
		args := append([]string{"controller", "submit", scenario, "--register-timeout", "1h"}, base...)
		return append(args, extra...)
	}
	if out, code := runCLI(t, submitArgs("--no-queue", "--wait-admitted")...); code != 3 {
		t.Fatalf("--no-queue with --wait-admitted: exit %d %s", code, out)
	}
	if out, code := runCLI(t, submitArgs("--queue-timeout", "-1s")...); code != 3 {
		t.Fatalf("negative --queue-timeout: exit %d %s", code, out)
	}
	out, code := runCLI(t, submitArgs()...)
	if code != 0 {
		t.Fatalf("first submit: exit %d %s", code, out)
	}
	first := fieldOf(out, "run_id")
	if out, code := runCLI(t, submitArgs("--no-queue")...); code != 3 {
		t.Fatalf("--no-queue while full: exit %d %s", code, out)
	}
	type result struct {
		out  string
		code int
	}
	admitted := make(chan result, 1)
	go func() {
		out, code := runCLI(t, submitArgs("--wait-admitted")...)
		admitted <- result{out, code}
	}()
	// The second run is queued: `controller runs` shows its place.
	deadline := time.Now().Add(10 * time.Second)
	for {
		out, _ := runCLI(t, append([]string{"controller", "runs"}, base...)...)
		if strings.Contains(out, "\tqueued\t") && strings.Contains(out, "queued: position 1, waiting for runs") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no queued run listed:\n%s", out)
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case r := <-admitted:
		t.Fatalf("--wait-admitted returned while queued: %d %s", r.code, r.out)
	case <-time.After(300 * time.Millisecond):
	}
	if out, code := runCLI(t, append([]string{"controller", "cancel", first}, base...)...); code != 0 {
		t.Fatalf("cancel: %d %s", code, out)
	}
	select {
	case r := <-admitted:
		if r.code != 0 || !strings.Contains(r.out, "join_token") || strings.Count(r.out, "\n") < 6 {
			t.Fatalf("--wait-admitted: exit %d\n%s", r.code, r.out)
		}
		second := fieldOf(r.out, "run_id")
		// A third run waits behind it, and is cancelled while queued:
		// --wait-admitted then exits 3.
		third := make(chan result, 1)
		go func() {
			out, code := runCLI(t, submitArgs("--wait-admitted")...)
			third <- result{out, code}
		}()
		var id string
		deadline := time.Now().Add(10 * time.Second)
		for id == "" {
			out, _ := runCLI(t, append([]string{"controller", "runs"}, base...)...)
			for line := range strings.SplitSeq(out, "\n") {
				if f := strings.Split(line, "\t"); len(f) > 2 && f[2] == "queued" && f[0] != second {
					id = f[0]
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("third run never queued:\n%s", out)
			}
			time.Sleep(50 * time.Millisecond)
		}
		if out, code := runCLI(t, append([]string{"controller", "cancel", id}, base...)...); code != 0 {
			t.Fatalf("cancel queued: %d %s", code, out)
		}
		select {
		case r := <-third:
			if r.code != 3 || !strings.Contains(r.out, "cancelled while queued") {
				t.Fatalf("--wait-admitted of a cancelled queued run: exit %d\n%s", r.code, r.out)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("--wait-admitted did not return after its run was cancelled")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("--wait-admitted did not return after the run was admitted")
	}
}

// fieldOf is the value of the "name value" line of submit's output.
func fieldOf(out, name string) string {
	for line := range strings.SplitSeq(out, "\n") {
		if v, ok := strings.CutPrefix(line, name+" "); ok {
			return v
		}
	}
	return ""
}

// `controller runs` follows next_page_token to the last page, so it lists
// every run however small the controller's pages are.
func TestControllerRunsFollowsPages(t *testing.T) {
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	const secret = "runs-pages-test-secret-0123456789abcdef"
	host, err := controller.NewHost(controller.HostOptions{
		Secret: secret, Dir: t.TempDir(), Compile: compileHostedPlan,
		MaxRuns: 1, MaxQueued: 3, Poll: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = host.Serve(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		_ = host.Shutdown(ctx)
	})
	admin := controller.IssueToken(secret, controller.RoleOperator, "admin")
	base := []string{"--controller", lis.Addr().String(), "--token", admin}
	scenario := filepath.Join(dir, "scenario.yaml")
	ids := map[string]bool{}
	for range 3 {
		out, code := runCLI(t, append([]string{"controller", "submit", scenario, "--register-timeout", "1h"}, base...)...)
		if code != 0 {
			t.Fatalf("submit: exit %d %s", code, out)
		}
		ids[fieldOf(out, "run_id")] = true
	}
	old := runsPageSize
	runsPageSize = 1
	defer func() { runsPageSize = old }()
	out, code := runCLI(t, append([]string{"controller", "runs"}, base...)...)
	if code != 0 {
		t.Fatalf("runs: exit %d %s", code, out)
	}
	listed := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		listed[strings.Split(line, "\t")[0]] = true
	}
	if len(listed) != len(ids) {
		t.Fatalf("listed %d runs, want %d:\n%s", len(listed), len(ids), out)
	}
	for id := range ids {
		if !listed[id] {
			t.Fatalf("run %s not listed:\n%s", id, out)
		}
	}
}

// `controller runs` lists runs in progress first, then newest first, then
// by run id, whatever order the controller's pages came in.
func TestSortRunSummaries(t *testing.T) {
	at := func(s int64) *timestamppb.Timestamp { return timestamppb.New(time.Unix(s, 0)) }
	runs := []*workerv1.RunSummary{
		{RunId: "old-done", CreateTime: at(1), FinishTime: at(5)},
		{RunId: "new-done", CreateTime: at(4), FinishTime: at(6)},
		{RunId: "old-live", CreateTime: at(2)},
		{RunId: "b-live", CreateTime: at(3)},
		{RunId: "a-live", CreateTime: at(3)},
	}
	sortRunSummaries(runs)
	var got []string
	for _, r := range runs {
		got = append(got, r.GetRunId())
	}
	if want := "a-live b-live old-live new-done old-done"; strings.Join(got, " ") != want {
		t.Fatalf("order %v, want %s", got, want)
	}
}
