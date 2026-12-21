package rawstream

import (
	"errors"
	"io"

	"google.golang.org/grpc"
)

// TalkMethod is the echo service's bidi stream method, and the method the
// grpcstream adapter calls when a step names none.
const TalkMethod = "/typhon.stream.v1.EchoService/Talk"

// EchoServiceDesc is a hand-written bidi service. Talk echoes each client frame.
var EchoServiceDesc = grpc.ServiceDesc{
	ServiceName: "typhon.stream.v1.EchoService",
	HandlerType: (*echoService)(nil),
	Streams: []grpc.StreamDesc{{
		StreamName:    "Talk",
		Handler:       echoTalk,
		ServerStreams: true,
		ClientStreams: true,
	}},
	Metadata: "typhon/stream/v1/echo.proto",
}

// echoService exists so RegisterService can type-check a non-nil implementation.
// EchoServiceDesc does not dispatch through it.
type echoService interface {
	Talk(grpc.ServerStream) error
}

func echoTalk(_ any, stream grpc.ServerStream) error {
	for {
		var req []byte
		err := stream.RecvMsg(&req)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.SendMsg(&req); err != nil {
			return err
		}
	}
}
