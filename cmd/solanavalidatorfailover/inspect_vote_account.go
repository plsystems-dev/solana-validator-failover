package solanavalidatorfailover

import (
	"context"
	"encoding/json"
	"time"

	"github.com/sol-strategies/solana-validator-failover/internal/solana"
	"github.com/solana-foundation/solana-go/v2/rpc"
	"github.com/spf13/cobra"
)

func newInspectVoteAccountCommand() *cobra.Command {
	var url, account, commitment string
	cmd := &cobra.Command{
		Use: "inspect-vote-account", Short: "read canonical public vote-account state from the selected RPC",
		Args: cobra.NoArgs, SilenceUsage: true,
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(cmd.Context(), 8*time.Second)
			defer cancel()
			state, err := solana.InspectVoteAccount(ctx, url, account, rpc.CommitmentType(commitment))
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(state)
		},
	}
	cmd.Flags().StringVar(&url, "rpc-url", "", "local validator RPC URL")
	cmd.Flags().StringVar(&account, "vote-account", "", "public vote-account address")
	cmd.Flags().StringVar(&commitment, "commitment", "finalized", "account commitment")
	_ = cmd.MarkFlagRequired("rpc-url")
	_ = cmd.MarkFlagRequired("vote-account")
	return cmd
}

func init() { rootCmd.AddCommand(newInspectVoteAccountCommand()) }
