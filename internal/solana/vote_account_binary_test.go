package solana

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	bin "github.com/gagliardetto/binary"
	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/programs/vote"
	"github.com/solana-foundation/solana-go/v2/rpc"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

type realVoteFixture struct {
	VoteAccount string `json:"vote_account"`
	Account     struct {
		Result rpc.GetMultipleAccountsResult `json:"result"`
	} `json:"account"`
	Votes struct {
		Result rpc.GetVoteAccountsResult `json:"result"`
	} `json:"votes"`
	Epoch struct {
		Result rpc.GetEpochInfoResult `json:"result"`
	} `json:"epoch"`
}

func loadRealVoteFixture(t *testing.T) realVoteFixture {
	t.Helper()
	data, err := os.ReadFile("testdata/iris-vote-account.json")
	require.NoError(t, err)
	var f realVoteFixture
	require.NoError(t, json.Unmarshal(data, &f))
	return f
}
func TestBinaryVoteAccountMatchesAgaveFixture(t *testing.T) {
	f := loadRealVoteFixture(t)
	decoded, err := decodeVoteAccount(f.Account.Result.Value[0].Data.GetBinary(), solanago.MustPublicKeyFromBase58(f.VoteAccount))
	require.NoError(t, err)
	expected := f.Votes.Result.Current[0]
	require.Equal(t, expected.NodePubkey, decoded.State.NodePubkey)
	require.Equal(t, expected.LastVote, decoded.State.LastVote)
	require.Equal(t, expected.RootSlot, decoded.State.RootSlot)
	require.Equal(t, expected.Commission, decoded.State.Commission)
	require.Equal(t, expected.InflationRewardsCommissionBps, decoded.State.InflationRewardsCommissionBps)
	// getVoteAccounts returns only the recent credit history; the account retains 64 epochs.
	require.Equal(t, expected.EpochCredits, decoded.State.EpochCredits[len(decoded.State.EpochCredits)-len(expected.EpochCredits):])
	require.Zero(t, decoded.State.ActivatedStake, "never invent epoch stake")
	require.False(t, decoded.State.EpochVoteAccount)
}
func TestBinaryVoteAccountRejectsMalformedCountsAndTruncation(t *testing.T) {
	f := loadRealVoteFixture(t)
	data := f.Account.Result.Value[0].Data.GetBinary()
	for _, length := range []int{0, 3, 80, 144, 193, 200} {
		_, err := decodeVoteAccount(data[:length], solanago.MustPublicKeyFromBase58(f.VoteAccount))
		require.Error(t, err)
	}
	for _, offset := range []int{193, 223} {
		bad := append([]byte(nil), data...)
		binary.LittleEndian.PutUint64(bad[offset:offset+8], ^uint64(0))
		_, err := decodeVoteAccount(bad, solanago.MustPublicKeyFromBase58(f.VoteAccount))
		require.Error(t, err)
	}
	bad := append([]byte(nil), data...)
	binary.LittleEndian.PutUint32(bad[:4], 99)
	_, err := decodeVoteAccount(bad, solanago.MustPublicKeyFromBase58(f.VoteAccount))
	require.Error(t, err)
}
func TestCanonicalLegacyVoteAccountInspection(t *testing.T) {
	key := solanago.NewWallet().PublicKey()
	root := uint64(100)
	for _, version := range []vote.VoteStateVersion{vote.VoteStateVersionV3, vote.VoteStateVersionV1_14_11} {
		state := vote.VoteStateVersions{Version: version}
		voters := vote.AuthorizedVoters{Voters: []vote.AuthorizedVoter{{Epoch: 1, Pubkey: key}}}
		if version == vote.VoteStateVersionV3 {
			state.V3 = &vote.VoteStateV3{NodePubkey: key, Commission: 5, RootSlot: &root, AuthorizedVoters: voters, PriorVoters: vote.NewPriorVotersCircBuf()}
		} else {
			state.V1_14_11 = &vote.VoteState1_14_11{NodePubkey: key, Commission: 5, RootSlot: &root, AuthorizedVoters: voters, PriorVoters: vote.NewPriorVotersCircBuf()}
		}
		var b bytes.Buffer
		require.NoError(t, state.MarshalWithEncoder(bin.NewBinEncoder(&b)))
		decoded, err := decodeVoteAccount(b.Bytes(), key)
		require.NoError(t, err)
		require.Equal(t, key, decoded.State.NodePubkey)
		require.Equal(t, root, decoded.State.RootSlot)
		require.Nil(t, decoded.BLS)
	}
}
func TestVoteAccountCapabilityFallbackUsesSameLocalBank(t *testing.T) {
	for _, scenario := range []string{"http501", "rpc-method-not-found", "http429", "missing-supported", "wrong-owner", "executable", "stale-context", "future-vote", "missing-account"} {
		for _, local := range []bool{false, true} {
			t.Run(scenario+map[bool]string{false: "-cluster", true: "-local"}[local], func(t *testing.T) {
				f := loadRealVoteFixture(t)
				var binaryReads atomic.Int64
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req struct {
						ID     any               `json:"id"`
						Method string            `json:"method"`
						Params []json.RawMessage `json:"params"`
					}
					require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
					if req.Method == "getMultipleAccounts" {
						binaryReads.Add(1)
					}
					var result any
					switch req.Method {
					case "getVoteAccounts":
						if scenario == "http429" {
							http.Error(w, "rate limited", 429)
							return
						}
						if scenario == "missing-supported" {
							result = map[string]any{"current": []any{}, "delinquent": []any{}}
							break
						}
						if scenario == "rpc-method-not-found" {
							_ = json.NewEncoder(w).Encode(map[string]any{"id": req.ID, "jsonrpc": "2.0", "error": map[string]any{"code": -32601, "message": "Method not found"}})
							return
						}
						http.Error(w, "not implemented", 501)
						return
					case "getSlot":
						result = f.Account.Result.Context.Slot
					case "getMultipleAccounts":
						var keys []string
						require.NoError(t, json.Unmarshal(req.Params[0], &keys))
						require.Equal(t, []string{f.VoteAccount}, keys)
						var options map[string]any
						require.NoError(t, json.Unmarshal(req.Params[1], &options))
						require.Equal(t, "base64", options["encoding"])
						require.Equal(t, float64(f.Account.Result.Context.Slot), options["minContextSlot"])
						if scenario == "wrong-owner" {
							f.Account.Result.Value[0].Owner = solanago.SystemProgramID
						}
						if scenario == "executable" {
							f.Account.Result.Value[0].Executable = true
						}
						if scenario == "stale-context" {
							f.Account.Result.Context.Slot--
						}
						if scenario == "future-vote" {
							state, err := vote.DecodeVoteAccount(f.Account.Result.Value[0].Data.GetBinary())
							require.NoError(t, err)
							state.V4.Votes[len(state.V4.Votes)-1].Lockout.Slot = f.Account.Result.Context.Slot + 1
							var b bytes.Buffer
							require.NoError(t, state.MarshalWithEncoder(bin.NewBinEncoder(&b)))
							f.Account.Result.Value[0].Data = rpc.DataBytesOrJSONFromBytes(b.Bytes())
						}
						if scenario == "missing-account" {
							f.Account.Result.Value[0] = nil
						}
						result = f.Account.Result
					default:
						t.Errorf("unexpected RPC %s", req.Method)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"id": req.ID, "jsonrpc": "2.0", "result": result})
				}))
				defer server.Close()
				client := NewRPCClient(NewClientParams{LocalRPCURL: server.URL, ClusterRPCURL: server.URL})
				account, err := client.GetVoteAccountState(context.Background(), f.VoteAccount, local, rpc.CommitmentFinalized)
				if scenario == "http501" || scenario == "rpc-method-not-found" {
					require.NoError(t, err)
					require.Equal(t, f.Votes.Result.Current[0].LastVote, account.LastVote)
				} else {
					require.Error(t, err)
				}
				if scenario == "http429" || scenario == "missing-supported" {
					require.Zero(t, binaryReads.Load())
				}
			})
		}
	}
}
func TestInspectVoteAccountUsesEffectiveEpochAndBase58BLS(t *testing.T) {
	for _, scenario := range []string{"valid", "epoch-change"} {
		t.Run(scenario, func(t *testing.T) {
			f := loadRealVoteFixture(t)
			epochCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID     any    `json:"id"`
					Method string `json:"method"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
				var result any
				switch req.Method {
				case "getEpochInfo":
					epochCalls++
					epoch := f.Epoch.Result
					epoch.AbsoluteSlot = f.Account.Result.Context.Slot
					if scenario == "epoch-change" && epochCalls == 2 {
						epoch.Epoch++
					}
					result = epoch
				case "getSlot":
					result = f.Account.Result.Context.Slot
				case "getMultipleAccounts":
					result = f.Account.Result
				default:
					t.Errorf("unexpected mutation/request %s", req.Method)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"id": req.ID, "jsonrpc": "2.0", "result": result})
			}))
			defer server.Close()
			result, err := InspectVoteAccount(context.Background(), server.URL, f.VoteAccount, rpc.CommitmentFinalized)
			if scenario == "epoch-change" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, f.Votes.Result.Current[0].NodePubkey.String(), result.NodePubkey)
			require.Equal(t, result.NodePubkey, result.AuthorizedVoter)
			require.Equal(t, f.Votes.Result.Current[0].LastVote, result.LastVote)
			require.NotEmpty(t, result.BLSPubkeyCompressed)
		})
	}
}
