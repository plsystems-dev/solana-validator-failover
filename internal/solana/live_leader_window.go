package solana

import (
	"context"
	"fmt"
	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/rpc"
	"math"
	"time"
)

// CheckLiveLeaderWindow is the read-only HA compatibility guard. It runs before
// demotion; no independent RPC is added to the upstream handoff critical path.
func CheckLiveLeaderWindow(url, identity string, average, minimum time.Duration, lag uint64) (bool, error) {
	pubkey, err := solanago.PublicKeyFromBase58(identity)
	if err != nil {
		return false, err
	}
	_, available, err := liveLeaderWindow(rpc.New(url), pubkey, average, lag)
	if err != nil {
		return false, err
	}
	return available >= minimum, nil
}

func liveLeaderWindow(reader *rpc.Client, pubkey solanago.PublicKey, average time.Duration, maxSlotLag ...uint64) (bool, time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	started := time.Now()
	epoch, err := reader.GetEpochInfo(ctx, rpc.CommitmentConfirmed)
	if err != nil {
		return false, 0, fmt.Errorf("failed to get epoch info: %w", err)
	}
	if epoch == nil || epoch.SlotsInEpoch == 0 || epoch.SlotIndex >= epoch.SlotsInEpoch || epoch.AbsoluteSlot < epoch.SlotIndex {
		return false, 0, fmt.Errorf("invalid epoch coverage")
	}
	// The SDK calls this field Epoch, but Solana expects an absolute slot.
	schedule, err := reader.GetLeaderScheduleWithOpts(ctx, &rpc.GetLeaderScheduleOpts{Epoch: &epoch.AbsoluteSlot, Commitment: rpc.CommitmentConfirmed})
	if err != nil {
		return false, 0, fmt.Errorf("failed to get leader schedule: %w", err)
	}
	if schedule == nil {
		return false, 0, fmt.Errorf("leader schedule is unavailable")
	}
	current, err := reader.GetEpochInfo(ctx, rpc.CommitmentConfirmed)
	if err != nil {
		return false, 0, fmt.Errorf("failed to refresh epoch info: %w", err)
	}
	if current == nil || current.Epoch != epoch.Epoch || current.SlotsInEpoch != epoch.SlotsInEpoch || current.SlotIndex >= current.SlotsInEpoch || current.AbsoluteSlot < current.SlotIndex || current.AbsoluteSlot-current.SlotIndex != epoch.AbsoluteSlot-epoch.SlotIndex || current.AbsoluteSlot < epoch.AbsoluteSlot {
		return false, 0, fmt.Errorf("epoch changed or invalid while reading leader schedule")
	}
	first := current.AbsoluteSlot - current.SlotIndex
	var lookback uint64
	if len(maxSlotLag) > 1 {
		return false, 0, fmt.Errorf("invalid leader-window lookback")
	}
	if len(maxSlotLag) == 1 {
		lookback = maxSlotLag[0]
	}
	// A healthy source or destination may still be processing this many
	// slots behind the witness. Cover that entire interval before demotion.
	// At an epoch boundary we wait while active until the interval is known.
	if current.SlotIndex < lookback {
		return false, 0, nil
	}
	currentWindow := (current.AbsoluteSlot - lookback) / 4 * 4
	distance := current.SlotsInEpoch - current.SlotIndex
	onSchedule := false
	for _, relative := range schedule[pubkey] {
		if relative >= current.SlotsInEpoch {
			return false, 0, fmt.Errorf("leader slot is outside the covered epoch")
		}
		leader := first + relative
		if leader < currentWindow {
			continue
		}
		if leader <= current.AbsoluteSlot {
			return true, 0, nil
		}
		if delta := leader - current.AbsoluteSlot; delta < distance {
			distance, onSchedule = delta, true
		}
	}
	if average <= 0 || distance > uint64(math.MaxInt64/int64(average)) {
		return false, 0, fmt.Errorf("invalid leader-window duration")
	}
	available := time.Duration(distance)*average - time.Since(started)
	if available < 0 {
		available = 0
	}
	return onSchedule, available, nil
}
