package solanavalidatorfailover

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestVoteHistoryCommandNeedsNoConfigKeysOrNetwork(t *testing.T) {
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{43}, 32))
	public := key.Public().(ed25519.PublicKey)
	data := make([]byte, 188)
	binary.LittleEndian.PutUint64(data[68:76], 112)
	copy(data[76:108], public)
	copy(data[4:68], ed25519.Sign(key, data[76:]))
	file := filepath.Join(t.TempDir(), "history.bin")
	require.NoError(t, os.WriteFile(file, data, 0600))
	for _, valid := range []bool{true, false} {
		if !valid {
			data[4] ^= 1
			require.NoError(t, os.WriteFile(file, data, 0600))
		}
		root := &cobra.Command{Use: "test", PersistentPreRunE: func(*cobra.Command, []string) error { t.Fatal("validator config/network pre-run invoked"); return nil }}
		root.AddCommand(newValidateVoteHistoryCommand())
		var output bytes.Buffer
		root.SetOut(&output)
		root.SetErr(&output)
		root.SetArgs([]string{"validate-vote-history", "--file", file, "--identity", solanago.PublicKeyFromBytes(public).String()})
		err := root.Execute()
		if valid {
			require.NoError(t, err)
			require.Contains(t, output.String(), "valid Alpenglow")
		} else {
			require.Error(t, err)
		}
		got, err := os.ReadFile(file)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}
