package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/correlator"
	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/spf13/cobra"
)

func newCorrelator() *cobra.Command {
	var listen, corrToken string
	var n, id int
	var maxQueued int64
	cmd := &cobra.Command{
		Use:   "correlator",
		Short: "Serve one correlation partition over HTTP",
		Long: `Serve one correlation partition over HTTP.

Workers do not use this role yet: each worker keeps its own local
correlator, so a delivery sent here never reaches a journey that waits on an
await step, and that step times out.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if n < 1 {
				n = 1
			}
			eng := correlator.New(correlator.WithMaxQueuedBytes(maxQueued))
			if corrToken == "" {
				corrToken = envvar.Get("TYPHON_CORRELATOR_TOKEN")
			}
			if corrToken == "" && !isLoopback(listen) {
				return &ExitError{Code: 3, Err: fmt.Errorf("correlator: listening on %s without a token; pass --token (or TYPHON_CORRELATOR_TOKEN), or listen on a loopback address", listen)}
			}
			role := &correlator.Role{Eng: eng, N: n, ID: id, Token: corrToken}
			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s\n", lis.Addr())
			srv := &http.Server{
				Handler:           role.Handler(),
				ReadHeaderTimeout: 10 * time.Second,
				IdleTimeout:       2 * time.Minute,
			}
			stop := context.AfterFunc(cmd.Context(), func() { _ = srv.Close() })
			defer stop()
			err = srv.Serve(lis)
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9091", "HTTP listen address")
	cmd.Flags().IntVar(&n, "partitions", 1, "partition count")
	cmd.Flags().IntVar(&id, "id", 0, "this role's partition id")
	cmd.Flags().Int64Var(&maxQueued, "max-queued-bytes", correlator.DefaultMaxQueuedBytes, "payload bytes held for keys nobody awaits yet; deliveries past it are refused")
	cmd.Flags().StringVar(&corrToken, "token", "", "bearer token every request must carry (or set TYPHON_CORRELATOR_TOKEN); required unless --listen is loopback")
	return cmd
}
