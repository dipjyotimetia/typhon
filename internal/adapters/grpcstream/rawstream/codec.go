// Package rawstream holds what the grpcstream adapter and the servers it
// talks to share: the "raw" gRPC codec, which carries frames as plain bytes
// without a protobuf schema, and the hand-written bidi echo service. It is a
// leaf so a server (the mock server, tests) can use them without linking the
// adapter.
package rawstream

import (
	"errors"

	"google.golang.org/grpc/encoding"
)

// CodecName is the codec's gRPC content subtype: callers pass
// grpc.CallContentSubtype(CodecName), and servers pick the codec by it.
const CodecName = "raw"

// Codec transports []byte without a protobuf schema. Importing this package
// registers it with gRPC.
type Codec struct{}

// Name returns CodecName.
func (Codec) Name() string { return CodecName }

// Marshal returns a copy of the frame; v is a []byte or *[]byte.
func (Codec) Marshal(v any) ([]byte, error) {
	b, err := asBytes(v)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), b...), nil
}

// Unmarshal copies data into v, which must be a non-nil *[]byte.
func (Codec) Unmarshal(data []byte, v any) error {
	dst, ok := v.(*[]byte)
	if !ok || dst == nil {
		return errors.New("grpcstream: codec expects *[]byte")
	}
	*dst = append([]byte(nil), data...)
	return nil
}

func asBytes(v any) ([]byte, error) {
	switch m := v.(type) {
	case *[]byte:
		if m == nil {
			return nil, nil
		}
		return *m, nil
	case []byte:
		return m, nil
	default:
		return nil, errors.New("grpcstream: codec expects *[]byte")
	}
}

func init() {
	encoding.RegisterCodec(Codec{})
}
