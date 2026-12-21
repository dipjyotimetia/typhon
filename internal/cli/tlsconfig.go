package cli

import (
	"crypto/tls"

	"github.com/dipjyotimetia/typhon/internal/controller"
)

// clientTLS returns the TLS config a dialing command asked for, or nil for
// plaintext. Any TLS flag turns TLS on, so a half-set pair such as --tls-key
// alone reaches controller.ClientTLS and fails there instead of quietly
// sending a bearer token over plaintext.
func clientTLS(on bool, f controller.ClientTLSFiles) (*tls.Config, error) {
	if !on && f == (controller.ClientTLSFiles{}) {
		return nil, nil
	}
	return controller.ClientTLS(f)
}

// serverTLS returns the TLS config a listening command asked for, or nil
// for plaintext when no TLS flag is set.
func serverTLS(f controller.ServerTLSFiles) (*tls.Config, error) {
	if f == (controller.ServerTLSFiles{}) {
		return nil, nil
	}
	return controller.ServerTLS(f)
}
