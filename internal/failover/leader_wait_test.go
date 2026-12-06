package failover

import (
	"context"
	"testing"
	"time"

	"github.com/sol-strategies/solana-validator-failover/internal/solana"
	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"
)

func TestFrozenSlotCannotHoldTransitionIndefinitely(t *testing.T) {
	c := newTestClient(slotSequenceMock([]uint64{100}))
	defer c.cancel()
	c.handoffTimeout = 40 * time.Millisecond
	started := time.Now()
	_, err := c.waitUntilStartOfNextSlot()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), time.Second)
}

func TestSlotWaitHonorsCancellation(t *testing.T) {
	c := newTestClient(slotSequenceMock([]uint64{100}))
	c.cancel()
	_, err := c.waitUntilStartOfNextSlot()
	require.ErrorIs(t, err, context.Canceled)
}

func TestLeaderWindowRetainsUpstreamMinimumAndHonorsDeadline(t *testing.T) {
	mock := solana.NewMockClient().WithGetTimeToNextLeaderSlotForPubkey(func(solanago.PublicKey) (bool, time.Duration, error) {
		return true, 3 * time.Minute, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, WaitForLeaderWindow(ctx, mock, solanago.PublicKey{}, 5*time.Minute, true), context.DeadlineExceeded)
	require.ErrorContains(t, WaitForLeaderWindow(context.Background(), mock, solanago.PublicKey{}, 5*time.Minute, false), "need 5m")
	require.NoError(t, WaitForLeaderWindow(context.Background(), mock, solanago.PublicKey{}, 2*time.Minute, false))
}

func TestDisabledLeaderWaitDoesNotCallRPC(t *testing.T) {
	mock := solana.NewMockClient().WithGetTimeToNextLeaderSlotForPubkey(func(solanago.PublicKey) (bool, time.Duration, error) {
		t.Fatal("disabled leader check made a network RPC")
		return false, 0, nil
	})
	require.NoError(t, WaitForLeaderWindow(context.Background(), mock, solanago.PublicKey{}, 0, false))
	c := newTestClient(mock)
	defer c.cancel()
	require.NoError(t, c.waitMinTimeToLeaderSlot())
}
