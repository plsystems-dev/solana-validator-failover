package solanavalidatorfailover

import (
	"fmt"

	"github.com/sol-strategies/solana-validator-failover/internal/failover"
	"github.com/spf13/cobra"
)

func newValidateVoteHistoryCommand() *cobra.Command {
	var path, identity string
	cmd := &cobra.Command{
		Use:          "validate-vote-history",
		Short:        "verify a signed Alpenglow vote-history file using the current client format",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		// Validation intentionally needs no config, keys, RPC or update checks.
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := failover.ValidateNativeVoteHistoryFile(path, identity); err != nil {
				return err
			}
			_, err := fmt.Fprintln(cmd.OutOrStdout(), "valid Alpenglow vote history")
			return err
		},
	}
	cmd.Flags().StringVar(&path, "file", "", "vote-history file to read")
	cmd.Flags().StringVar(&identity, "identity", "", "expected active identity public key")
	_ = cmd.MarkFlagRequired("file")
	_ = cmd.MarkFlagRequired("identity")
	return cmd
}

func init() { rootCmd.AddCommand(newValidateVoteHistoryCommand()) }
