package failover

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"
)

func signedHAHistory(t *testing.T, votedCount, voteCount int) ([]byte, string, ed25519.PrivateKey) {
	t.Helper()
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{42}, ed25519.SeedSize))
	public := key.Public().(ed25519.PublicKey)
	var body bytes.Buffer
	body.Write(public)
	u64 := func(n uint64) { require.NoError(t, binary.Write(&body, binary.LittleEndian, n)) }
	u64(uint64(votedCount))
	for i := 0; i < votedCount; i++ {
		u64(uint64(100 + i))
	}
	for i := 0; i < 5; i++ {
		u64(0)
	}
	if voteCount > 0 {
		u64(1)
		u64(100)
		u64(uint64(voteCount))
		for i := 0; i < voteCount; i++ {
			body.WriteByte(2)
			u64(100)
			body.Write([]byte{1, 0})
		}
	} else {
		u64(0)
	}
	u64(0)
	u64(0)
	u64(99)
	data := make([]byte, 76+body.Len())
	binary.LittleEndian.PutUint64(data[68:76], uint64(body.Len()))
	copy(data[76:], body.Bytes())
	copy(data[4:68], ed25519.Sign(key, data[76:]))
	return data, solanago.PublicKeyFromBytes(public).String(), key
}

func TestNativeAlpenglowHistoryValidatesFullSignedStructure(t *testing.T) {
	full, active, key := signedHAHistory(t, 4055, 4)
	require.Len(t, full, 32688)
	require.NoError(t, validateNativeVoteHistory(full, active))
	for _, scenario := range []string{"empty", "wrong-version", "bad-length", "bad-signature", "wrong-identity", "count-overflow", "invalid-tag"} {
		t.Run(scenario, func(t *testing.T) {
			data, identity, _ := signedHAHistory(t, 1, 1)
			resign := false
			switch scenario {
			case "empty":
				data = nil
			case "wrong-version":
				data[0] = 1
			case "bad-length":
				data[68] ^= 1
			case "bad-signature":
				data[4] ^= 1
			case "wrong-identity":
				identity = "11111111111111111111111111111111"
			case "count-overflow":
				binary.LittleEndian.PutUint64(data[108:116], ^uint64(0))
				resign = true
			case "invalid-tag":
				data[188] = 7
				resign = true

			}
			if resign {
				copy(data[4:68], ed25519.Sign(key, data[76:]))
			}
			require.Error(t, validateNativeVoteHistory(data, identity))
		})
	}
}

// These are all accepted by the current ag_vote_history_de parser. The
// preflight must not impose an old Tower-size cap or extra ordering rules.
func TestNativeAlpenglowHistoryMatchesCurrentClientEnvelope(t *testing.T) {
	for _, scenario := range []string{"large", "outer-padding", "signed-trailing", "map-slot-different", "slot-below-root"} {
		t.Run(scenario, func(t *testing.T) {
			data, active, key := signedHAHistory(t, 1, 1)
			switch scenario {
			case "large":
				data, active, key = signedHAHistory(t, 65536, 4)
			case "outer-padding":
				data = append(data, make([]byte, 65536)...)
			case "signed-trailing":
				data = append(data, 1, 2, 3)
				binary.LittleEndian.PutUint64(data[68:76], uint64(len(data)-76))
			case "map-slot-different":
				binary.LittleEndian.PutUint64(data[189:197], 101)
			case "slot-below-root":
				binary.LittleEndian.PutUint64(data[len(data)-8:], 101)
			}
			bodyLen := binary.LittleEndian.Uint64(data[68:76])
			copy(data[4:68], ed25519.Sign(key, data[76:76+bodyLen]))
			require.NoError(t, validateNativeVoteHistory(data, active))
			path := filepath.Join(t.TempDir(), "history.bin")
			require.NoError(t, os.WriteFile(path, data, 0600))
			require.NoError(t, ValidateNativeVoteHistoryFile(path, active))
		})
	}
}

func TestNativeAlpenglowHistoryBoundsAndFileTypes(t *testing.T) {
	data, active, _ := signedHAHistory(t, 1, 1)
	path := filepath.Join(t.TempDir(), "history.bin")
	require.NoError(t, os.WriteFile(path, data, 0600))
	f, err := os.OpenFile(path, os.O_WRONLY, 0600)
	require.NoError(t, err)
	// Sparse padding exercises the whole supported file size without allocating
	// 18 GiB. Only the small signed body is mapped and verified.
	require.NoError(t, f.Truncate(nativeVoteHistoryMax))
	require.NoError(t, ValidateNativeVoteHistoryFile(path, active))
	require.NoError(t, f.Truncate(nativeVoteHistoryMax+1))
	require.Error(t, ValidateNativeVoteHistoryFile(path, active))
	require.NoError(t, f.Close())
	link := filepath.Join(t.TempDir(), "link")
	require.NoError(t, os.Symlink(path, link))
	require.Error(t, ValidateNativeVoteHistoryFile(link, active))
	require.Error(t, ValidateNativeVoteHistoryFile(t.TempDir(), active))
	binary.LittleEndian.PutUint64(data[68:76], ^uint64(0))
	require.Error(t, validateNativeVoteHistory(data, active))
}
