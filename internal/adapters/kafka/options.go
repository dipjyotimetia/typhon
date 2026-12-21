package kafka

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Prepare config keys for the producer and consumer (adapters.kafka.* in a
// scenario: compression, linger, batchMaxBytes, maxBufferedRecords, acks,
// idempotent, startOffset). Unset keys keep franz-go's defaults: snappy
// compression (none when the broker cannot take it), 10 ms linger,
// 1,000,012-byte batches, 50,000 buffered records, acks from all in-sync
// replicas with the idempotent producer, and a new group starting at the
// earliest offset.
const (
	optCompression        = "compression"
	optLinger             = "linger"
	optBatchMaxBytes      = "batch_max_bytes"
	optMaxBufferedRecords = "max_buffered_records"
	optAcks               = "acks"
	optIdempotent         = "idempotent"
	optStartOffset        = "start_offset"
)

// Acks values.
const (
	acksAll    = "all"
	acksLeader = "leader"
	acksNone   = "none"
)

// clientOptions are the producer's and the consumers' franz-go options
// from Prepare config, and the acks the producer uses.
type clientOptions struct {
	producer []kgo.Opt
	consumer []kgo.Opt
	acks     string
}

// parseClientOptions reads and validates the producer and consumer keys.
func parseClientOptions(cfg map[string]string) (clientOptions, error) {
	out := clientOptions{acks: acksAll}
	get := func(k string) (string, bool) {
		v, ok := cfg[k]
		v = strings.TrimSpace(v)
		return v, ok && v != ""
	}
	if v, ok := get(optCompression); ok {
		var codec kgo.CompressionCodec
		switch strings.ToLower(v) {
		case "none":
			codec = kgo.NoCompression()
		case "gzip":
			codec = kgo.GzipCompression()
		case "snappy":
			codec = kgo.SnappyCompression()
		case "lz4":
			codec = kgo.Lz4Compression()
		case "zstd":
			codec = kgo.ZstdCompression()
		default:
			return out, fmt.Errorf("kafka: compression %q: want none, gzip, snappy, lz4 or zstd", v)
		}
		// No fallback: a broker that cannot take the codec fails the
		// produce, rather than the run measuring another codec.
		out.producer = append(out.producer, kgo.ProducerBatchCompression(codec))
	}
	if v, ok := get(optLinger); ok {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return out, fmt.Errorf("kafka: linger %q: want a duration of 0 or more, such as 5ms", v)
		}
		out.producer = append(out.producer, kgo.ProducerLinger(d))
	}
	if v, ok := get(optBatchMaxBytes); ok {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 || n > math.MaxInt32 {
			return out, fmt.Errorf("kafka: batchMaxBytes %q: want a byte count from 1 to %d", v, math.MaxInt32)
		}
		out.producer = append(out.producer, kgo.ProducerBatchMaxBytes(int32(n)))
	}
	if v, ok := get(optMaxBufferedRecords); ok {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return out, fmt.Errorf("kafka: maxBufferedRecords %q: want a count of 1 or more", v)
		}
		out.producer = append(out.producer, kgo.MaxBufferedRecords(n))
	}
	if v, ok := get(optAcks); ok {
		switch strings.ToLower(v) {
		case acksAll:
			out.acks = acksAll
		case acksLeader:
			out.acks = acksLeader
			out.producer = append(out.producer, kgo.RequiredAcks(kgo.LeaderAck()))
		case acksNone:
			out.acks = acksNone
			out.producer = append(out.producer, kgo.RequiredAcks(kgo.NoAck()))
		default:
			return out, fmt.Errorf("kafka: acks %q: want all, leader or none", v)
		}
	}
	idempotent := out.acks == acksAll
	if v, ok := get(optIdempotent); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return out, fmt.Errorf("kafka: idempotent %q: want true or false", v)
		}
		if b && out.acks != acksAll {
			return out, fmt.Errorf("kafka: idempotent needs acks all (acks is %s)", out.acks)
		}
		idempotent = b
	}
	if !idempotent {
		out.producer = append(out.producer, kgo.DisableIdempotentWrite())
	}
	if v, ok := get(optStartOffset); ok {
		switch strings.ToLower(v) {
		case "earliest":
			out.consumer = append(out.consumer, kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
		case "latest":
			out.consumer = append(out.consumer, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()))
		default:
			return out, fmt.Errorf("kafka: startOffset %q: want earliest or latest", v)
		}
	}
	return out, nil
}
