package ws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/coder/websocket"

	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// Regression: every error that was not a close frame was transport, so a
// message over the read limit or a malformed frame counted as a socket
// error. They are protocol now; a broken connection stays transport.
func TestClassifyProtocolErrors(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("failed to read: %w: read limited at 32769 bytes", websocket.ErrMessageTooBig), opmeta.ClassProtocol},
		{errors.New("failed to read frame header: received unknown opcode opcode(11)"), opmeta.ClassProtocol},
		{errors.New("failed to get reader: received continuation frame without text or binary frame"), opmeta.ClassProtocol},
		{&net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}, opmeta.ClassTransport},
		{fmt.Errorf("failed to read frame header: %w", io.EOF), opmeta.ClassTransport},
	} {
		if _, class, _ := classify(ctx, tc.err); class != tc.want {
			t.Errorf("%v: class %q, want %q", tc.err, class, tc.want)
		}
		if opmeta.SocketErrorClass(opmeta.ClassProtocol) {
			t.Fatal("protocol errors must not count as socket errors")
		}
	}
}
