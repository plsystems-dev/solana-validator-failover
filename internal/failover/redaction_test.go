package failover

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/sol-strategies/solana-validator-failover/internal/hooks"
	"github.com/sol-strategies/solana-validator-failover/internal/identities"
	"github.com/stretchr/testify/require"
)

func TestTUIErrorBoundaryAndWireOmitRPCCredentials(t *testing.T) {
	endpoint := "https://user:password@rpc.example/path-secret?key=query-secret&second=second-secret"
	for _, formatted := range []bool{false, true} {
		var wire bytes.Buffer
		stream := &Stream{encoder: gob.NewEncoder(&wire)}
		if formatted {
			stream.SetErrorMessagef("HTTP429 rate limit: %v", errors.New(endpoint))
		} else {
			stream.SetErrorMessage("HTTP429 rate limit: " + endpoint)
		}
		require.NoError(t, stream.Encode())
		for _, result := range []string{stream.GetErrorMessage(), wire.String()} {
			require.Contains(t, result, "HTTP429 rate limit")
			require.Contains(t, result, "rpc.example")
			for _, secret := range []string{"user:", "password", "path-secret", "query-secret", "second-secret"} {
				require.NotContains(t, result, secret)
			}
		}
	}
}

func TestConfirmationPlanRedactsDisplayedCommandButKeepsExecutionCommand(t *testing.T) {
	endpoint := "https://user:password@rpc.example/path-secret?key=query-secret&second=second-secret"
	stream := &Stream{}
	ids := &identities.Identities{Active: &identities.Identity{PubKeyStr: "active"}, Passive: &identities.Identity{PubKeyStr: "passive"}}
	stream.SetActiveNodeInfo(&NodeInfo{Hostname: "source", Identities: ids, SetIdentityCommand: "validator-command --rpc " + endpoint})
	stream.SetPassiveNodeInfo(&NodeInfo{Hostname: "destination", Identities: ids, SetIdentityCommand: "validator-command"})
	stream.SetIsDryRunFailover(true)
	read, write, err := os.Pipe()
	require.NoError(t, err)
	previous := os.Stdout
	os.Stdout = write
	t.Cleanup(func() { os.Stdout = previous; read.Close(); write.Close() })
	output := make(chan []byte, 1)
	go func() { data, _ := io.ReadAll(read); output <- data }()
	err = stream.ConfirmFailover(hooks.FailoverHooks{}, hooks.RollbackConfig{}, endpoint, endpoint, true)
	require.NoError(t, write.Close())
	os.Stdout = previous
	require.NoError(t, err)
	rendered := string(<-output)
	require.Contains(t, rendered, "rpc.example")
	for _, secret := range []string{"user:", "password", "path-secret", "query-secret", "second-secret"} {
		require.NotContains(t, rendered, secret)
	}
	require.Contains(t, stream.GetActiveNodeInfo().SetIdentityCommand, endpoint)
}
