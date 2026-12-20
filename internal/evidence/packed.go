package evidence

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"sync"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
)

// NewPackedHistogram constructs an empty sparse HDR histogram with Typhon
// defaults. It has the dense histogram's geometry and V2 encoding (the
// bytes are identical), but its memory grows with the buckets it uses, a
// few kilobytes for a typical latency series instead of ~196 KB.
func NewPackedHistogram() *hdr.PackedHistogram {
	return hdr.NewPacked(LowestTrackableNano, HighestTrackableNano, int(SignificantFigures))
}

// RecordClamped records nanos into p, clamped to the evidence range so the
// sample is kept, as the recorders do.
func RecordClamped(p *hdr.PackedHistogram, nanos int64) {
	if nanos < LowestTrackableNano {
		nanos = LowestTrackableNano
	} else if nanos > HighestTrackableNano {
		nanos = HighestTrackableNano
	}
	_ = p.RecordValue(nanos)
}

// Dense is p as a dense histogram, for code that reads *hdr.Histogram.
func Dense(p *hdr.PackedHistogram) *hdr.Histogram {
	h := NewLatencyHistogram()
	if p != nil {
		p.MergeInto(h)
	}
	return h
}

// PackedToProto encodes p as evidence.v1.Histogram, byte for byte what
// ToProto gives for its dense equivalent.
func PackedToProto(seriesKey string, p *hdr.PackedHistogram) (*evidencev1.Histogram, error) {
	b, err := EncodePacked(p)
	if err != nil {
		return nil, err
	}
	return &evidencev1.Histogram{Config: DefaultConfig(), HdrCompressed: b, SeriesKey: seriesKey}, nil
}

// EncodePacked is p.Encode() with a pooled compressor. The library's Encode
// builds a new zlib writer, about 1.2 MB of deflate state, on every call;
// the recorder encodes every series on every interval snapshot, which made
// snapshots most of a run's allocation. The bytes are identical: the V2
// payload is written here from p's buckets with the same layout (header,
// zero-run RLE, ZigZag LEB128) and compressed at the same level.
//
// It assumes a conversion ratio of 1, which every histogram Typhon creates
// has. A histogram whose geometry is not Typhon's default is passed to the
// library's encoder. A nil histogram is an error.
func EncodePacked(p *hdr.PackedHistogram) ([]byte, error) {
	if p == nil {
		return nil, errors.New("evidence: encode nil histogram")
	}
	if !defaultGeometry(p.LowestTrackableValue(), p.HighestTrackableValue(), p.SignificantFigures()) {
		return p.Encode()
	}
	e := encoders.Get().(*packedEncoder)
	defer encoders.Put(e)

	inner := e.inner[:0]
	inner = append(inner, make([]byte, hdrHeaderSize)...)
	inner = appendPayload(inner, p)
	payloadLen := len(inner) - hdrHeaderSize
	binary.BigEndian.PutUint32(inner[0:], uint32(hdrEncodingCookie))
	binary.BigEndian.PutUint32(inner[4:], uint32(payloadLen))
	binary.BigEndian.PutUint32(inner[8:], 0) // normalizingIndexOffset
	binary.BigEndian.PutUint32(inner[12:], uint32(SignificantFigures))
	binary.BigEndian.PutUint64(inner[16:], uint64(p.LowestTrackableValue()))
	binary.BigEndian.PutUint64(inner[24:], uint64(p.HighestTrackableValue()))
	binary.BigEndian.PutUint64(inner[32:], math.Float64bits(1))
	e.inner = inner

	e.comp.Reset()
	e.comp.Write(make([]byte, 8)) // cookie and compressed length, filled below
	e.zw.Reset(&e.comp)
	if _, err := e.zw.Write(inner); err != nil {
		return nil, err
	}
	if err := e.zw.Close(); err != nil {
		return nil, err
	}
	raw := e.comp.Bytes()
	binary.BigEndian.PutUint32(raw[0:], uint32(hdrCompressedCookie))
	binary.BigEndian.PutUint32(raw[4:], uint32(len(raw)-8))
	out := make([]byte, base64.StdEncoding.EncodedLen(len(raw)))
	base64.StdEncoding.Encode(out, raw)
	if cap(e.inner) > maxPooledBuffer {
		e.inner = nil
	}
	if e.comp.Cap() > maxPooledBuffer {
		e.comp = bytes.Buffer{}
	}
	return out, nil
}

// HDR V2 constants, as the library writes them.
const (
	hdrHeaderSize       = 40
	hdrEncodingCookie   = hdr.V2EncodingCookieBase | 0x10
	hdrCompressedCookie = hdr.V2CompressedEncodingCookieBase | 0x10
	// maxPooledBuffer keeps a rare huge histogram from pinning its
	// buffers in the pool.
	maxPooledBuffer = 1 << 20
)

// Index geometry of the default histogram: unit magnitude floor(log2(lowest)),
// and half the sub-bucket count, the power of two that holds 2*10^sig.
var (
	unitMagnitude               = int32(bits.Len64(uint64(LowestTrackableNano)) - 1)
	subBucketHalfCountMagnitude = int32(bits.Len64(uint64(2*math.Pow10(int(SignificantFigures))-1))) - 1
	subBucketHalfCount          = int32(1) << subBucketHalfCountMagnitude
	subBucketMask               = uint64(2*subBucketHalfCount-1) << unitMagnitude
)

// countsIndexFor is the flat counts index of v in the default geometry.
func countsIndexFor(v int64) int32 {
	bucket := int32(bits.Len64(uint64(v)|subBucketMask)) - unitMagnitude - (subBucketHalfCountMagnitude + 1)
	sub := int32(v >> uint(bucket+unitMagnitude))
	return (bucket+1)<<subBucketHalfCountMagnitude + sub - subBucketHalfCount
}

// appendPayload appends the V2 counts payload of p: each index up to the
// one holding Max, a run of two or more empty indexes written as minus its
// length.
func appendPayload(dst []byte, p *hdr.PackedHistogram) []byte {
	limit := countsIndexFor(p.Max()) + 1
	next := int32(0)
	p.ForEachBucket(func(v, c int64) bool {
		i := countsIndexFor(v)
		if i >= limit {
			return false
		}
		if c == 0 {
			return true
		}
		dst = appendZeros(dst, i-next)
		dst = appendZigZag(dst, c)
		next = i + 1
		return true
	})
	return appendZeros(dst, limit-next)
}

func appendZeros(dst []byte, n int32) []byte {
	switch {
	case n <= 0:
		return dst
	case n == 1:
		return appendZigZag(dst, 0)
	default:
		return appendZigZag(dst, -int64(n))
	}
}

// appendZigZag appends v ZigZag encoded as HDR's LEB128 variant: seven bits
// a byte for the first eight bytes, and a full ninth byte.
func appendZigZag(dst []byte, v int64) []byte {
	u := uint64((v << 1) ^ (v >> 63))
	for range 8 {
		if u>>7 == 0 {
			return append(dst, byte(u))
		}
		dst = append(dst, byte(u&0x7f)|0x80)
		u >>= 7
	}
	return append(dst, byte(u))
}

// packedEncoder is the reusable state of one EncodePacked call.
type packedEncoder struct {
	zw    *zlib.Writer
	inner []byte
	comp  bytes.Buffer
}

var encoders = sync.Pool{New: func() any {
	// NewWriterLevel fails only on an invalid level.
	zw, _ := zlib.NewWriterLevel(nil, zlib.BestCompression)
	return &packedEncoder{zw: zw}
}}

// DecompressPacked decodes an HDR V2 payload into a sparse histogram, with
// the checks Decompress makes. Its counts, and so every statistic read from
// it, equal the dense decode's.
func DecompressPacked(data []byte) (*hdr.PackedHistogram, error) {
	if lo, hi, sig, ok := peekGeometry(data); ok && !defaultGeometry(lo, hi, sig) {
		return nil, geometryError(lo, hi, sig)
	}
	p, err := hdr.DecodePacked(data)
	if err != nil {
		return nil, err
	}
	if !defaultGeometry(p.LowestTrackableValue(), p.HighestTrackableValue(), p.SignificantFigures()) {
		return nil, geometryError(p.LowestTrackableValue(), p.HighestTrackableValue(), p.SignificantFigures())
	}
	return p, nil
}
