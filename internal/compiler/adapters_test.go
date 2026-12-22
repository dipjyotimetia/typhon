package compiler

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

func compileSrc(t *testing.T, src string) (*planv1.Plan, []Diagnostic) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := Compile([]string{path}, Options{})
	if err != nil && len(diags) == 0 {
		t.Fatal(err)
	}
	return plan, diags
}

func literalTemplate(t *testing.T, plan *planv1.Plan, id uint32) string {
	t.Helper()
	var sb strings.Builder
	for _, sg := range plan.GetTemplates()[id].GetSegments() {
		lit, ok := sg.GetPart().(*planv1.TemplateSegment_Literal)
		if !ok {
			sb.WriteString("0")
			continue
		}
		sb.Write(lit.Literal)
	}
	return sb.String()
}

const adaptersHead = "name: a\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\n"

const httpSteps = "scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n" +
	"      - {name: get, op: http, kind: get, url: 'http://127.0.0.1/x'}\n      - end: true\n"

// Regression (H7/H8): the adapters block reaches the plan as capability
// options, keyed as the adapters' Prepare reads them.
func TestAdaptersBlockLowersToOptions(t *testing.T) {
	src := adaptersHead + `adapters:
  http:
    http2: false
    proxy: http://proxy.internal:3128
    defaultTimeout: 30s
    maxBody: 10485760
    maxConnsPerHost: 64
    maxPendingDials: 0
    idleConnTimeout: 30s
    tls:
      caFile: ca.pem
      minVersion: "1.3"
      sessionResumption: perClient
      keyExchange: [X25519MLKEM768, X25519]
      hosts:
        API.example.com: {sessionResumption: off, keyExchange: P-256, serverName: internal.example, certFile: c.pem, keyFile: k.pem}
  grpc:
    connsPerTarget: 8
    defaultTimeout: 5s
    protoset: [a.binpb, b.binpb]
    tls: true
  kafka:
    brokers: [b1:9092, b2:9092]
    sasl: {mechanism: scram-sha-512, username: load, password: secret://env/KAFKA_PASSWORD}
` + httpSteps
	plan, diags := compileSrc(t, src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	opts := map[string]map[string]string{}
	for i, c := range plan.GetCapabilities() {
		if i == 0 && c.GetAdapter() != "http" {
			t.Fatalf("capability 0 is %s; op: http must keep resolving to it", c.GetAdapter())
		}
		opts[c.GetAdapter()] = c.GetOptions()
	}
	want := map[string]map[string]string{
		"http": {"http2": "false", "proxy": "http://proxy.internal:3128", "default_timeout": "30s", "max_body": "10485760",
			"max_conns_per_host": "64", "max_pending_dials": "0", "tls.session_resumption": "per_client", "tls.key_exchange": "X25519MLKEM768,X25519", "tls.hosts.api.example.com.key_exchange": "P-256", "tls.hosts.api.example.com.session_resumption": "off", "idle_conn_timeout": "30s", "tls.ca_file": "ca.pem", "tls.min_version": "1.3",
			"tls.hosts.api.example.com.server_name": "internal.example", "tls.hosts.api.example.com.cert_file": "c.pem", "tls.hosts.api.example.com.key_file": "k.pem"},
		"grpc":  {"conns_per_target": "8", "default_timeout": "5s", "protoset": "a.binpb,b.binpb", "tls": "true"},
		"kafka": {"brokers": "b1:9092,b2:9092", "sasl.mechanism": "SCRAM-SHA-512", "sasl.username": "load", "sasl.password": "secret://env/KAFKA_PASSWORD"},
	}
	for name, kv := range want {
		for k, v := range kv {
			if got := opts[name][k]; got != v {
				t.Errorf("%s.%s = %q, want %q", name, k, got, v)
			}
		}
		if len(opts[name]) != len(kv) {
			t.Errorf("%s options %v", name, opts[name])
		}
	}
}

func TestAdaptersBlockErrors(t *testing.T) {
	for _, tc := range []struct{ name, block string }{
		{"unknown adapter", "adapters:\n  ftp: {x: 1}\n"},
		{"unknown option", "adapters:\n  http: {http3: true}\n"},
		{"bad bool", "adapters:\n  http: {http2: maybe}\n"},
		{"bad duration", "adapters:\n  grpc: {defaultTimeout: soon}\n"},
		{"bad tls key", "adapters:\n  http: {tls: {caFiles: x}}\n"},
		{"bad session resumption", "adapters:\n  http: {tls: {sessionResumption: sometimes}}\n"},
		{"bad key exchange", "adapters:\n  http: {tls: {keyExchange: [X25519, X448]}}\n"},
		{"empty key exchange", "adapters:\n  http: {tls: {keyExchange: []}}\n"},
		{"bad pending dials", "adapters:\n  http: {maxPendingDials: -1}\n"},
		{"bad tls version", "adapters:\n  http: {tls: {minVersion: '2.0'}}\n"},
		{"plain password", "adapters:\n  kafka: {sasl: {mechanism: PLAIN, username: u, password: hunter2}}\n"},
		{"bad mechanism", "adapters:\n  kafka: {sasl: {mechanism: GSSAPI, username: u, password: secret://env/X}}\n"},
		{"secret for an option that is none", "adapters:\n  websocket: {tls: {caFile: 'secret://env/X'}}\n"},
		{"secret in a list", "adapters:\n  kafka: {brokers: ['b1:9092', 'secret://env/X']}\n"},
		{"secret user name", "adapters:\n  kafka: {sasl: {mechanism: PLAIN, username: 'secret://env/U', password: 'secret://env/X'}}\n"},
		{"unknown secret provider", "adapters:\n  http: {proxy: 'secret://vault/X'}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, diags := compileSrc(t, adaptersHead+tc.block+httpSteps)
			if len(diags) == 0 {
				t.Fatal("no diagnostic")
			}
		})
	}
}

// Regression (A3/H6): websocket and kafka steps take their extra fields
// from payload, and kinds are checked against the adapter.
func TestPayloadAndAdapterKinds(t *testing.T) {
	src := adaptersHead + `capabilities:
  - adapter: websocket
  - adapter: kafka
scenarios:
  - name: s
    workload: closed:1
    slots: 1
    steps:
      - op: websocket
        kind: ws_connect
        url: ws://127.0.0.1/chat
        headers: {Authorization: "Bearer {{0}}"}
        payload: {subprotocols: [chat.v2]}
      - op: websocket
        kind: ws_receive
        payload: {count: 3, match: "done-{{0}}"}
      - op: kafka
        kind: produce
        payload: {topic: orders, value: "v{{0}}"}
      - end: true
`
	plan, diags := compileSrc(t, src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	got := []string{}
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv1.Opcode_OPCODE_OP {
			got = append(got, literalTemplate(t, plan, st.GetTemplateIndex()))
		}
	}
	for i, s := range got {
		if !json.Valid([]byte(s)) {
			t.Fatalf("template %d is not JSON: %s", i, s)
		}
	}
	if !strings.Contains(got[0], `"subprotocols":["chat.v2"]`) || !strings.Contains(got[1], `"count":3`) || !strings.Contains(got[2], `"topic":"orders"`) {
		t.Fatalf("templates %q", got)
	}

	bad := adaptersHead + "capabilities:\n  - adapter: websocket\nscenarios:\n  - name: s\n    workload: closed:1\n    steps:\n" +
		"      - {op: websocket, kind: send, url: 'ws://127.0.0.1/'}\n      - end: true\n"
	if _, diags := compileSrc(t, bad); len(diags) == 0 {
		t.Fatal("unknown websocket kind accepted")
	}
	reserved := adaptersHead + httpSteps[:len(httpSteps)-len("      - end: true\n")] +
		"      - {op: http, kind: get, url: 'http://127.0.0.1/', payload: {url: x}}\n      - end: true\n"
	if _, diags := compileSrc(t, reserved); len(diags) == 0 {
		t.Fatal("payload.url accepted")
	}
}

// ws_receive's match and failOn take a string or a list of strings; other
// shapes, a non-positive count and a misspelt failOn fail at compile time
// instead of at run time.
func TestWSReceivePayloadChecked(t *testing.T) {
	head := adaptersHead + `capabilities:
  - adapter: websocket
scenarios:
  - name: s
    workload: closed:1
    steps:
      - op: websocket
        kind: ws_receive
        payload: `
	for _, ok := range []string{
		`{match: ack}`,
		`{match: [ack, pong], failOn: ['"error"', nack]}`,
		`{failOn: '"type":"error"', count: 2}`,
	} {
		plan, diags := compileSrc(t, head+ok+"\n")
		if len(diags) > 0 {
			t.Fatalf("%s: %v", ok, diags)
		}
		for _, st := range plan.GetSteps() {
			if st.GetOpcode() == planv1.Opcode_OPCODE_OP {
				if s := literalTemplate(t, plan, st.GetTemplateIndex()); !json.Valid([]byte(s)) {
					t.Fatalf("%s: not JSON: %s", ok, s)
				}
			}
		}
	}
	for _, bad := range []string{
		`{match: 3}`,
		`{match: [ack, 3]}`,
		`{failOn: {x: y}}`,
		`{count: 0}`,
		`{fail_on: error}`,
	} {
		if _, diags := compileSrc(t, head+bad+"\n"); len(diags) == 0 {
			t.Fatalf("%s: no diagnostic", bad)
		}
	}
}

// A grpcstream pause is a duration or a range; anything else fails at
// compile time.
func TestGRPCStreamPauseChecked(t *testing.T) {
	head := adaptersHead + `scenarios:
  - name: s
    workload: closed:1
    slots: 1
    steps:
      - op: grpcstream
        kind: bidi
        url: '{"target":"127.0.0.1:1"}'
        payload: `
	for _, ok := range []string{`{pause: 20ms}`, `{pause: 10ms-50ms}`, `{pause: "{{0}}"}`} {
		if _, diags := compileSrc(t, head+ok+"\n"); len(diags) > 0 {
			t.Fatalf("%s: %v", ok, diags)
		}
	}
	for _, bad := range []string{`{pause: fast}`, `{pause: 50ms-10ms}`, `{pause: 3}`, `{pause: 2h}`} {
		if _, diags := compileSrc(t, head+bad+"\n"); len(diags) == 0 {
			t.Fatalf("%s: no diagnostic", bad)
		}
	}
}

// The proxy may be a secret, and one with its password in the plan is
// warned about: the plan is part of the evidence.
func TestProxySecret(t *testing.T) {
	for proxy, warned := range map[string]bool{
		"secret://env/PROXY": false, "http://proxy:3128": false, "http://u@proxy:3128": false, "http://u:hunter2@proxy:3128": true,
	} {
		plan, diags := compileSrc(t, adaptersHead+"adapters:\n  http: {proxy: '"+proxy+"'}\n"+httpSteps)
		if len(diags) > 0 {
			t.Fatal(diags)
		}
		if got := plan.GetCapabilities()[0].GetOptions()["proxy"]; got != proxy {
			t.Errorf("proxy %q, want %q", got, proxy)
		}
		warns := strings.Join(Warnings(plan), "\n")
		if strings.Contains(warns, "secret://") != warned || strings.Contains(warns, "hunter2") {
			t.Errorf("%s: warnings %q", proxy, warns)
		}
	}
}
