package failover

import (
	"context"
	"fmt"
	"time"

	"github.com/charmbracelet/log"
	"github.com/sol-strategies/solana-validator-failover/internal/solana"
	solanago "github.com/solana-foundation/solana-go/v2"
)

// WaitForLeaderWindow is the existing upstream leader wait, also exposed for a
// read-only wait before the managed wrapper acquires its role-transition locks.
// With wait=false it performs one final check without holding the locks waiting
// for a leader window. No additional slot/lookback policy is introduced here.
func WaitForLeaderWindow(ctx context.Context, client solana.ClientInterface, identity solanago.PublicKey, minimum time.Duration, wait bool) error {
	if minimum <= 0 {
		return nil
	}
	retries := 10
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("leader wait: %w", err)
		}
		onSchedule, next, err := client.GetTimeToNextLeaderSlotForPubkeyContext(ctx, identity)
		if err == nil {
			if !onSchedule || next >= minimum {
				return nil
			}
			if !wait {
				return fmt.Errorf("next leader slot in %s, need %s; retry the read-only wait", next, minimum)
			}
			log.Info("waiting for leader window", "next_leader", next, "minimum", minimum)
		} else {
			if !wait || retries == 0 {
				return fmt.Errorf("leader schedule: %w", err)
			}
			retries--
			log.Debug("leader schedule unavailable", "err", err, "retries_remaining", retries)
		}
		if err := waitContext(ctx, 2*time.Second); err != nil {
			return fmt.Errorf("leader wait: %w", err)
		}
	}
}

func waitContext(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
