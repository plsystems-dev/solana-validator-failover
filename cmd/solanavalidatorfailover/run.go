package solanavalidatorfailover

import (
	"fmt"
	"github.com/sol-strategies/solana-validator-failover/internal/failover"
	"github.com/sol-strategies/solana-validator-failover/internal/validator"
	"github.com/spf13/cobra"
)

var (
	requireDryRun bool
	// Validator available to all commands
	transitionFD          int
	deferConfirmation     bool
	notADrill             bool
	noWaitForHealthy      bool
	noMinTimeToLeaderSlot bool
	autoConfirm           bool
	rollbackEnabled       bool
	toPeer                string
	runCmd                = &cobra.Command{
		Use:          "run",
		Short:        "run a failover - automatically detects what to do based on the node's role (active or passive)",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if loadedConfig == nil {
				return fmt.Errorf("config was not loaded before running command")
			}

			v, err := validator.NewFromConfig(&loadedConfig.Validator)
			if err != nil {
				return fmt.Errorf("failed to create validator: %w", err)
			}

			if requireDryRun && notADrill {
				return fmt.Errorf("--require-dry-run conflicts with --not-a-drill")
			}
			var journal *failover.TransitionJournal
			if transitionFD != 0 {
				if !notADrill {
					return fmt.Errorf("dry runs must not open a transition journal")
				}
				journal, err = failover.OpenTransitionJournal(transitionFD)
				if err != nil {
					return fmt.Errorf("open transition journal: %w", err)
				}
				defer journal.Close()
			}
			err = v.Failover(validator.FailoverParams{
				RequireDryRun:         requireDryRun,
				TransitionJournal:     journal,
				DeferConfirmation:     deferConfirmation,
				NotADrill:             notADrill, // ignored when run on active node
				NoWaitForHealthy:      noWaitForHealthy,
				NoMinTimeToLeaderSlot: noMinTimeToLeaderSlot, // ignored when run on passive node
				AutoConfirm:           autoConfirm,
				RollbackEnabled:       rollbackEnabled,
				ToPeer:                toPeer,
			})
			if err != nil {
				return fmt.Errorf("failed to failover: %w", err)
			}
			return nil
		},
	}
)

func init() {
	runCmd.Flags().BoolVar(&requireDryRun, "require-dry-run", false, "refuse a peer requesting a real identity mutation (managed dry run)")
	runCmd.Flags().IntVar(&transitionFD, "transition-fd", 0, "already-open root transition journal descriptor (managed wrapper)")
	runCmd.Flags().BoolVar(&deferConfirmation, "defer-confirmation", false, "confirm independent voting after managed role locks are released")
	runCmd.Flags().BoolVar(&notADrill, "not-a-drill", false, "execute failover for real (not a drill)")
	runCmd.Flags().BoolVar(&noWaitForHealthy, "no-wait-for-healthy", false, "don't wait for node to report being healthy by calling <config.validator.rpc_address>/health")
	runCmd.Flags().BoolVar(&noMinTimeToLeaderSlot, "no-min-time-to-leader-slot", false, "when run on an active node, don't wait until it has no leader slots in the next <config.validator.min_time_to_leader_slot> (default: 5m) - ignored when run on a passive node")
	runCmd.Flags().BoolVarP(&autoConfirm, "yes", "y", false, "automatically answer yes to all prompts")
	runCmd.Flags().BoolVarP(&rollbackEnabled, "rollback-enabled", "r", false, "force-enable rollback regardless of the rollback.enabled config value")
	runCmd.Flags().StringVar(&toPeer, "to-peer", "", "when run on an active node, auto-select a peer by name or IP address (skips interactive prompt)")
	rootCmd.AddCommand(runCmd)
}
