package compiler

import (
	"strings"
	"testing"
)

// The Kafka producer and consumer options lower to the adapter's Prepare
// keys; out-of-range or unknown values are refused at compile time.
func TestKafkaClientOptions(t *testing.T) {
	src := adaptersHead + `adapters:
  kafka:
    brokers: [b1:9092]
    compression: zstd
    linger: 0s
    batchMaxBytes: 262144
    maxBufferedRecords: 10000
    acks: leader
    idempotent: false
    startOffset: latest
` + httpSteps
	plan, diags := compileSrc(t, src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	var got map[string]string
	for _, c := range plan.GetCapabilities() {
		if c.GetAdapter() == "kafka" {
			got = c.GetOptions()
		}
	}
	want := map[string]string{
		"compression": "zstd", "linger": "0s", "batch_max_bytes": "262144", "max_buffered_records": "10000",
		"acks": "leader", "idempotent": "false", "start_offset": "latest",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q (all: %v)", k, got[k], v, got)
		}
	}

	for _, bad := range []struct{ opt, want string }{
		{"compression: brotli", "adapters.kafka.compression must be one of gzip, lz4, none, snappy, zstd"},
		{"acks: quorum", "adapters.kafka.acks must be one of all, leader, none"},
		{"startOffset: newest", "adapters.kafka.startOffset must be one of earliest, latest"},
		{"batchMaxBytes: 0", "adapters.kafka.batchMaxBytes must be from 1 to 2147483647"},
		{"maxBufferedRecords: 3000000000", "adapters.kafka.maxBufferedRecords must be from 1 to 2147483647"},
		{"linger: -1ms", "adapters.kafka.linger must be a duration of 0 or more"},
		{"acks: none\n    idempotent: true", "the idempotent producer needs acks: all (acks is none)"},
	} {
		_, diags := compileSrc(t, adaptersHead+"adapters:\n  kafka:\n    "+bad.opt+"\n"+httpSteps)
		found := false
		for _, d := range diags {
			if strings.Contains(d.Message, bad.want) {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: diagnostics %v, want %q", bad.opt, diags, bad.want)
		}
	}
}
