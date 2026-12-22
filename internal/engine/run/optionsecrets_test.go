package run

import (
	"bytes"
	"context"
	"encoding/base64"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

const proxyPlan = `name: p
seed: 1
hardEnd: 5s
allowHosts: [127.0.0.1]
adapters:
  http: {proxy: 'secret://env/LOAD_PROXY'}
scenarios:
  - name: s
    workload: closed:2
    steps:
      - {name: get, op: http, kind: get, url: 'http://127.0.0.1:1/x'}
      - end: true
`

// A proxy given as secret://env/NAME carries the run's requests, and its
// value is nowhere in what the run writes, also when the proxy refuses it.
func TestSecretProxyIsUsedAndNeverShown(t *testing.T) {
	for name, status := range map[string]int{"accepted": 200, "refused": 407} {
		t.Run(name, func(t *testing.T) {
			const user, pass = "loaduser", "hunter2+/x"
			cred := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
			var through atomic.Int64
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Host == "127.0.0.1:1" && r.Header.Get("Proxy-Authorization") == "Basic "+cred {
					through.Add(1)
				}
				// A proxy that repeats what it was sent.
				w.WriteHeader(status)
				_, _ = w.Write([]byte("you sent " + r.Header.Get("Proxy-Authorization") + " for " + pass))
			}))
			defer proxy.Close()
			u, _ := url.Parse(proxy.URL)
			u.User = url.UserPassword(user, pass)
			t.Setenv("LOAD_PROXY", u.String())
			out := filepath.Join(t.TempDir(), "out")
			var log, debug bytes.Buffer
			_, err := Execute(context.Background(), Config{
				Plan: compileYAML(t, proxyPlan), OutDir: out, AllowHosts: []string{"127.0.0.1"}, Lab: true,
				Status: &log, HTTPDebug: &debug, HTTPDebugN: 5,
			})
			if err != nil {
				t.Fatal(err)
			}
			if through.Load() != 2 {
				t.Errorf("%d requests went through the proxy, want 2", through.Load())
			}
			shown := map[string]string{"status": log.String(), "http-debug": debug.String()}
			_ = filepath.WalkDir(out, func(path string, d fs.DirEntry, _ error) error {
				if !d.IsDir() {
					raw, err := os.ReadFile(path)
					if err != nil {
						t.Error(err)
					}
					shown[path] = string(raw)
				}
				return nil
			})
			for where, text := range shown {
				for _, form := range []string{pass, url.QueryEscape(pass), u.User.String(), cred} {
					if strings.Contains(text, form) {
						t.Errorf("%s shows %q", where, form)
					}
				}
			}
		})
	}
}

// A bad proxy secret stops the run, and the error does not repeat it.
func TestBadSecretProxyIsRefused(t *testing.T) {
	for name, value := range map[string]string{
		"empty": "", "blank": " ", "no scheme": "load:hunter2@proxy:3128", "scheme": "hunter2://load:hunter2@proxy:3128",
		"control": "http://load:hunter2\x01@proxy", "port": "http://load@proxy:hunter2",
	} {
		t.Setenv("LOAD_PROXY", value)
		sum, err := Execute(context.Background(), Config{
			Plan: compileYAML(t, proxyPlan), OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}, Lab: true,
		})
		if err == nil || sum.ExitCode != 3 || !strings.Contains(err.Error(), "proxy") || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: exit %d, err %v", name, sum.ExitCode, err)
		}
	}
}

// A secret given for an option its adapter does not read as one would be
// dropped, and the run would go on without the option.
func TestSecretOptionsNobodyReadsAreRefused(t *testing.T) {
	t.Setenv("OPT", "v")
	for adapter, opts := range map[string][]string{
		"http":       {"local_addrs", "tls.ca_file", "connection_mode"},
		"grpc":       {"protoset", "tls.server_name"},
		"grpcstream": {"tls.key_file"},
		"websocket":  {"tls.ca_file"},
		"kafka":      {"brokers", "client_id", "sasl.username"},
	} {
		for _, opt := range opts {
			plan := &planv1.Plan{Capabilities: []*planv1.Capability{{Adapter: adapter, Options: map[string]string{opt: "secret://env/OPT"}}}}
			_, _, err := adapterOptions(context.Background(), Config{Plan: plan}, adapter)
			if err == nil || !strings.Contains(err.Error(), "adapters."+adapter+" "+opt) {
				t.Errorf("%s %s: err %v", adapter, opt, err)
			}
		}
	}
	for adapter, opt := range map[string]string{"http": "proxy", "kafka": "sasl.password", "orders-db": "dsn"} {
		plan := &planv1.Plan{Capabilities: []*planv1.Capability{{Adapter: adapter, Options: map[string]string{opt: "secret://env/OPT"}}}}
		_, secrets, err := adapterOptions(context.Background(), Config{Plan: plan}, adapter)
		if err != nil || secrets[opt] != "v" {
			t.Errorf("%s %s: secrets %v, err %v", adapter, opt, secrets, err)
		}
	}
}
