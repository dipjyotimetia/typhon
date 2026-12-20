package cli

import (
	"fmt"

	"github.com/spf13/cobra"
)

func newHistory() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "history list <dir>",
		Short: "List stored run summaries",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if args[0] != "list" {
				return &ExitError{Code: 3, Err: fmt.Errorf("history: unknown subcommand %s", args[0])}
			}
			return listHistory(cmd.OutOrStdout(), args[1])
		},
	}
	return cmd
}
