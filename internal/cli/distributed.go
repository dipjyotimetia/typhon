package cli

import (
	"cmp"
	"net"

	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/dipjyotimetia/typhon/internal/execid"
)

// secretEnv names the environment variable that may carry the auth secret, so
// it need not appear in process arguments or pod specs.
const secretEnv = "TYPHON_SECRET"

// joinNonceEnv carries the per-run join nonce for the controller.
const joinNonceEnv = "TYPHON_JOIN_NONCE"

// executionEnv carries a strict execution id to the controller and workers.
const executionEnv = "TYPHON_EXECUTION_ID"

// resolveExecution returns the --execution-id flag or its environment
// variable, checked; empty means the legacy (non-strict) profile.
func resolveExecution(flag string) (string, error) {
	id := cmp.Or(flag, envvar.Get(executionEnv))
	if id == "" {
		return "", nil
	}
	if err := execid.Check(id); err != nil {
		return "", err
	}
	return id, nil
}

// validNonce allows 16-128 characters of [A-Za-z0-9._-].
func validNonce(s string) bool {
	if len(s) < 16 || len(s) > 128 {
		return false
	}
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-'
		if !ok {
			return false
		}
	}
	return true
}

// listenTCP opens the controller's listener. Tests replace it to make the
// server fail.
var listenTCP = net.Listen

// tokenEnv carries a pre-issued worker token, so a worker can authenticate
// without holding the secret that mints operator tokens.
const tokenEnv = "TYPHON_TOKEN"

// engineVersion names this build for the controller's fleet check, so
// workers from different releases cannot share one run, and for the
// merged evidence.
func engineVersion() string {
	if Commit != "" {
		return version() + "+" + Commit
	}
	return version()
}

func resolveSecret(flag string) string {
	if flag != "" {
		return flag
	}
	return envvar.Get(secretEnv)
}
