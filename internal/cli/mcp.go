package cli

import (
	"github.com/dipjyotimetia/typhon/internal/mcp"
	"github.com/spf13/cobra"
)

func newMCP() *cobra.Command {
	return &cobra.Command{
		Use:   "mcp",
		Short: "Serve plan tools over stdio MCP",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return mcp.NewServer().Serve(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout())
		},
	}
}
