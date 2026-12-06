package solanavalidatorfailover

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/sol-strategies/solana-validator-failover/internal/validator"
	"github.com/spf13/cobra"
)

func newWaitLeaderCommand() *cobra.Command {
	var timeout time.Duration
	var checkOnly bool
	cmd := &cobra.Command{
		Use: "wait-leader", Short: "read-only upstream leader-window wait", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if loadedConfig == nil {
				return fmt.Errorf("configuration unavailable")
			}
			if timeout <= 0 {
				return fmt.Errorf("timeout must be positive")
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
			defer cancel()
			return validator.WaitForLeaderWindow(ctx, &loadedConfig.Validator, checkOnly)
		},
	}
	cmd.Flags().DurationVar(&timeout, "timeout", 30*time.Minute, "maximum read-only wait")
	cmd.Flags().BoolVar(&checkOnly, "check-only", false, "check once; do not wait for a future leader window")
	return cmd
}

func newConfirmVotingCommand() *cobra.Command {
	return &cobra.Command{
		Use: "confirm-voting", Short: "read-only voting confirmation after a committed handoff", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if loadedConfig == nil {
				return fmt.Errorf("configuration unavailable")
			}
			result, err := validator.ConfirmVoting(cmd.Context(), &loadedConfig.Validator)
			if encodeErr := json.NewEncoder(cmd.OutOrStdout()).Encode(result); encodeErr != nil {
				return encodeErr
			}
			return err
		},
	}
}

func init() { rootCmd.AddCommand(newWaitLeaderCommand(), newConfirmVotingCommand()) }
