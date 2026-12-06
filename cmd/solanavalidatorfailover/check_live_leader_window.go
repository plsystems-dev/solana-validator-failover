package solanavalidatorfailover

import (
	"fmt"
	"time"

	"github.com/sol-strategies/solana-validator-failover/internal/config"
	"github.com/sol-strategies/solana-validator-failover/internal/solana"
	"github.com/spf13/cobra"
)

func newCheckLiveLeaderWindowCommand() *cobra.Command {
	var path, identity string
	cmd := &cobra.Command{
		Use:          "check-live-leader-window",
		Short:        "check the configured live Agave leader window once without changing validator state",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		// Do not initialize Validator, load private keys, run hooks or check updates.
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.NewFromFile(path)
			if err != nil {
				return fmt.Errorf("cannot load leader-window configuration")
			}
			v := cfg.Validator
			if v.Client.Family != "agave" || v.Identities.ActivePubkey == "" || v.Identities.ActivePubkey != identity {
				return fmt.Errorf("leader-window check requires matching configured Agave active public identity")
			}
			minimum, err := time.ParseDuration(v.Failover.MinimumTimeToLeaderSlot)
			if err != nil || minimum <= 38*time.Second {
				return fmt.Errorf("live leader-window minimum must exceed the 38-second command budget")
			}
			average, err := time.ParseDuration(v.AverageSlotDuration)
			if err != nil || average <= 0 {
				return fmt.Errorf("invalid configured slot duration")
			}
			if v.ClusterRPCURL == "" {
				return fmt.Errorf("an explicit observation RPC is required")
			}
			ready, err := solana.CheckLiveLeaderWindow(v.ClusterRPCURL, identity, average, minimum, 32)
			if err != nil {
				return err
			}
			if !ready {
				return fmt.Errorf("leader window is unsafe or epoch coverage is incomplete; validator state is unchanged")
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "safe live leader window")
			return err
		},
	}
	cmd.Flags().StringVar(&path, "config", "", "failover configuration to read")
	cmd.Flags().StringVar(&identity, "identity", "", "expected active public identity")
	_ = cmd.MarkFlagRequired("config")
	_ = cmd.MarkFlagRequired("identity")
	return cmd
}

func init() { rootCmd.AddCommand(newCheckLiveLeaderWindowCommand()) }
