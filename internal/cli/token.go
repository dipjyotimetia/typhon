package cli

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/spf13/cobra"
)

func newToken() *cobra.Command {
	var secret, role, subject, nonce string
	var ttl time.Duration
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Print a bearer token for the controller (viewer, operator, worker or join)",
		Long: `Print a bearer token signed with the run secret (--secret or ` + secretEnv + `).
A viewer token reads the dashboard, /api/status and the WatchRun stream; an
operator token can also drive the run. A worker token is one worker's identity.
--ttl gives a viewer, operator or worker token an expiry (0, the default,
never expires).

A join token (--subject is the run id, the scenario name) only registers
workers of that run: each worker gets its own token back, so a whole fleet can
share it without holding the secret. A join token always expires (--ttl,
default 24h) and carries a per-run nonce: pass --nonce, or one is generated
and printed on stderr. Start the controller with the same --join-nonce (or
TYPHON_JOIN_NONCE) so a join token minted for another run of the same
name cannot join this one.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --secret or %s is required", secretEnv)}
			}
			if err := controller.CheckSecret(secret); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: %w", err)}
			}
			switch role {
			case controller.RoleViewer, controller.RoleOperator, controller.RoleWorker, controller.RoleJoin:
			default:
				return &ExitError{Code: 3, Err: fmt.Errorf("token: unknown role %q", role)}
			}
			if subject == "" {
				return &ExitError{Code: 3, Err: errors.New("token: --subject is required")}
			}
			if strings.ContainsAny(subject, "|:") {
				return &ExitError{Code: 3, Err: errors.New("token: --subject may not contain '|' or ':'")}
			}
			if ttl < 0 {
				return &ExitError{Code: 3, Err: errors.New("token: --ttl must not be negative")}
			}
			if role == controller.RoleJoin {
				if ttl == 0 {
					ttl = controller.DefaultJoinTTL
				}
				if nonce == "" {
					n, err := controller.NewJoinNonce()
					if err != nil {
						return &ExitError{Code: 3, Err: err}
					}
					nonce = n
					fmt.Fprintf(cmd.ErrOrStderr(), "join nonce %s (start the controller with --join-nonce %s or %s=%s)\n", nonce, nonce, joinNonceEnv, nonce)
				}
				if !validNonce(nonce) {
					return &ExitError{Code: 3, Err: errors.New("token: --nonce must be 16-128 characters of [A-Za-z0-9._-]")}
				}
				fmt.Fprintln(cmd.OutOrStdout(), controller.IssueJoinToken(secret, subject, nonce, time.Now().Add(ttl)))
				return nil
			}
			if nonce != "" {
				return &ExitError{Code: 3, Err: errors.New("token: --nonce is only for join tokens")}
			}
			if ttl > 0 {
				fmt.Fprintln(cmd.OutOrStdout(), controller.IssueScopedToken(secret, role, subject, "", time.Now().Add(ttl)))
				return nil
			}
			fmt.Fprintln(cmd.OutOrStdout(), controller.IssueToken(secret, role, subject))
			return nil
		},
	}
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret, at least 32 bytes (or set "+secretEnv+")")
	cmd.Flags().StringVar(&role, "role", controller.RoleViewer, "viewer, operator, worker or join")
	cmd.Flags().StringVar(&subject, "subject", "", "who the token is for (for join: the run id)")
	cmd.Flags().DurationVar(&ttl, "ttl", 0, "token lifetime (join: default 24h; others: 0 never expires)")
	cmd.Flags().StringVar(&nonce, "nonce", "", "join: the run's nonce (default: a new random one, printed on stderr)")
	return cmd
}
