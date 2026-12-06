package validator

import (
	"context"
	"fmt"
	"time"

	"github.com/charmbracelet/log"
	"github.com/sol-strategies/solana-validator-failover/internal/failover"
	"github.com/sol-strategies/solana-validator-failover/internal/identities"
	"github.com/sol-strategies/solana-validator-failover/internal/solana"
	solanago "github.com/solana-foundation/solana-go/v2"
)

// Observation commands share the configured RPC policy without creating a
// handoff participant, touching identities, or taking role-transition locks.
func observationClient(cfg *Config) (solana.ClientInterface, string, error) {
	v := &Validator{logger: log.WithPrefix("observation")}
	if err := v.configureRPCClientWithURLs(cfg.RPCAddress, cfg.Cluster, cfg.ClusterRPCURL, cfg.ClusterRPCURLs, cfg.AverageSlotDuration); err != nil {
		return nil, "", err
	}
	ids, err := identities.NewFromConfig(&cfg.Identities)
	if err != nil {
		return nil, "", err
	}
	return v.solanaRPCClient, ids.Active.PubKey(), nil
}

func WaitForLeaderWindow(ctx context.Context, cfg *Config, checkOnly bool) error {
	client, identity, err := observationClient(cfg)
	if err != nil {
		return err
	}
	minimum, err := time.ParseDuration(cfg.Failover.MinimumTimeToLeaderSlot)
	if err != nil {
		return err
	}
	pubkey, err := solanago.PublicKeyFromBase58(identity)
	if err != nil {
		return err
	}
	return failover.WaitForLeaderWindow(ctx, client, pubkey, minimum, !checkOnly)
}

func ConfirmVoting(ctx context.Context, cfg *Config) (failover.VotingResult, error) {
	client, identity, err := observationClient(cfg)
	if err != nil {
		return failover.VotingResult{}, err
	}
	voting := cfg.Failover.Monitor.Voting
	timeout, err := time.ParseDuration(voting.Timeout)
	if err != nil {
		return failover.VotingResult{}, err
	}
	interval, err := time.ParseDuration(voting.PollInterval)
	if err != nil {
		return failover.VotingResult{}, err
	}
	if cfg.Client.VoteAccount == "" {
		return failover.VotingResult{}, fmt.Errorf("vote account required for independent confirmation")
	}
	return failover.VerifyVoting(ctx, client, identity, cfg.Client.VoteAccount, 0, failover.VotingConfig{
		Enabled: voting.Enabled, Timeout: timeout, PollInterval: interval,
	})
}
