package solana

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	bin "github.com/gagliardetto/binary"
	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/base58"
	"github.com/solana-foundation/solana-go/v2/programs/vote"
	"github.com/solana-foundation/solana-go/v2/rpc"
	"github.com/solana-foundation/solana-go/v2/rpc/jsonrpc"
)

func voteAccountsUnsupported(err error) bool {
	var rpcErr *jsonrpc.RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code == -32601 || rpcErr.Code == 501
	}
	var httpErr *jsonrpc.HTTPError
	return errors.As(err, &httpErr) && httpErr.Code == 501
}

type binaryAccountReader interface {
	GetSlot(context.Context, rpc.CommitmentType) (uint64, error)
	GetMultipleAccountsWithOpts(context.Context, []solanago.PublicKey, *rpc.GetMultipleAccountsOpts) (*rpc.GetMultipleAccountsResult, error)
}

type decodedVoteAccount struct {
	State  rpc.VoteAccountsResult
	Voters []vote.AuthorizedVoter
	BLS    *[48]byte
}

func readBinaryVoteAccount(ctx context.Context, client binaryAccountReader, key solanago.PublicKey, commitment rpc.CommitmentType) (uint64, *decodedVoteAccount, error) {
	head, err := client.GetSlot(ctx, commitment)
	if err != nil {
		return 0, nil, err
	}
	response, err := client.GetMultipleAccountsWithOpts(ctx, []solanago.PublicKey{key}, &rpc.GetMultipleAccountsOpts{
		Encoding: solanago.EncodingBase64, Commitment: commitment, MinContextSlot: &head,
	})
	if err != nil {
		return 0, nil, err
	}
	if response == nil || len(response.Value) != 1 || response.Value[0] == nil || response.Context.Slot < head {
		return 0, nil, fmt.Errorf("vote lookup returned missing or stale account data")
	}
	account := response.Value[0]
	if !account.Owner.Equals(solanago.VoteProgramID) || account.Executable || account.Data == nil {
		return 0, nil, fmt.Errorf("vote lookup returned an invalid vote-program account")
	}
	state, err := decodeVoteAccount(account.Data.GetBinary(), key)
	if err == nil && (state.State.LastVote > response.Context.Slot || state.State.RootSlot > response.Context.Slot) {
		return 0, nil, fmt.Errorf("vote account contains slots beyond its bank context")
	}
	return response.Context.Slot, state, err
}

// Binary fallback does not invent stake or epoch-membership data. Planned
// ownership validation and voting confirmation use only identity and vote slots.
func binaryVoteAccountState(ctx context.Context, client RPCClientInterface, key solanago.PublicKey, commitment rpc.CommitmentType) (*rpc.VoteAccountsResult, error) {
	reader, ok := client.(binaryAccountReader)
	if !ok {
		return nil, fmt.Errorf("RPC client does not support base64 vote-account reads")
	}
	_, decoded, err := readBinaryVoteAccount(ctx, reader, key, commitment)
	if err != nil {
		return nil, err
	}
	return &decoded.State, nil
}

// Bound serialized vector counts before using the SDK's canonical decoder,
// which otherwise allocates directly from those counts.
func decodeVoteAccount(data []byte, key solanago.PublicKey) (*decodedVoteAccount, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("truncated vote account")
	}
	version := vote.VoteStateVersion(binary.LittleEndian.Uint32(data[:4]))
	position := 4
	take := func(size int) bool {
		if size > len(data)-position {
			return false
		}
		position += size
		return true
	}
	option := func(size int) bool {
		if !take(1) {
			return false
		}
		switch data[position-1] {
		case 0:
			return true
		case 1:
			return take(size)
		default:
			return false
		}
	}
	vector := func(size int) bool {
		if !take(8) {
			return false
		}
		count := binary.LittleEndian.Uint64(data[position-8 : position])
		if count > uint64((len(data)-position)/size) {
			return false
		}
		return take(int(count) * size)
	}
	valid := false
	switch version {
	case vote.VoteStateVersionV4:
		valid = take(4*32+2*2+8) && option(48) && vector(1+8+4) && option(8) && vector(8+32) && vector(3*8) && take(2*8)
	case vote.VoteStateVersionV3, vote.VoteStateVersionV1_14_11:
		size := 1 + 8 + 4
		if version == vote.VoteStateVersionV1_14_11 {
			size = 8 + 4
		}
		valid = take(2*32+1) && vector(size) && option(8) && vector(8+32) && take(32*(32+8+8)+8+1) && vector(3*8) && take(2*8)
	}
	if !valid {
		return nil, fmt.Errorf("invalid or truncated vote account encoding")
	}
	var decoded vote.VoteStateVersions
	if err := decoded.UnmarshalWithDecoder(bin.NewBinDecoder(data)); err != nil {
		return nil, err
	}
	result := &decodedVoteAccount{State: rpc.VoteAccountsResult{VotePubkey: key}}
	var root *uint64
	var credits []vote.EpochCredit
	switch version {
	case vote.VoteStateVersionV4:
		v := decoded.V4
		result.State.NodePubkey = v.NodePubkey
		result.State.Commission = uint8(min((uint32(v.InflationRewardsCommissionBps)+99)/100, 255))
		result.State.InflationRewardsCommissionBps = &v.InflationRewardsCommissionBps
		if len(v.Votes) > 0 {
			result.State.LastVote = v.Votes[len(v.Votes)-1].Lockout.Slot
		}
		result.Voters, result.BLS, root, credits = v.AuthorizedVoters.Voters, v.BLSPubkeyCompressed, v.RootSlot, v.EpochCredits
	case vote.VoteStateVersionV3:
		v := decoded.V3
		result.State.NodePubkey, result.State.Commission = v.NodePubkey, v.Commission
		if len(v.Votes) > 0 {
			result.State.LastVote = v.Votes[len(v.Votes)-1].Lockout.Slot
		}
		result.Voters, root, credits = v.AuthorizedVoters.Voters, v.RootSlot, v.EpochCredits
	case vote.VoteStateVersionV1_14_11:
		v := decoded.V1_14_11
		result.State.NodePubkey, result.State.Commission = v.NodePubkey, v.Commission
		if len(v.Votes) > 0 {
			result.State.LastVote = v.Votes[len(v.Votes)-1].Slot
		}
		result.Voters, root, credits = v.AuthorizedVoters.Voters, v.RootSlot, v.EpochCredits
	}
	if root != nil {
		result.State.RootSlot = *root
	}
	for _, c := range credits {
		result.State.EpochCredits = append(result.State.EpochCredits, []uint64{c.Epoch, c.Credits, c.PrevCredits})
	}
	return result, nil
}

type VoteAccountInspection struct {
	VoteAccount         string `json:"vote_account"`
	ContextSlot         uint64 `json:"context_slot"`
	Epoch               uint64 `json:"epoch"`
	NodePubkey          string `json:"node_pubkey"`
	AuthorizedVoter     string `json:"authorized_voter"`
	BLSPubkeyCompressed string `json:"bls_pubkey_compressed"`
	LastVote            uint64 `json:"last_vote"`
	RootSlot            uint64 `json:"root_slot"`
}

// InspectVoteAccount reads public account state, never signers or identities.
func InspectVoteAccount(ctx context.Context, url, pubkey string, commitment rpc.CommitmentType) (*VoteAccountInspection, error) {
	key, err := solanago.PublicKeyFromBase58(pubkey)
	if err != nil {
		return nil, err
	}
	if commitment != rpc.CommitmentFinalized && commitment != rpc.CommitmentConfirmed && commitment != rpc.CommitmentProcessed {
		return nil, fmt.Errorf("invalid commitment")
	}
	client := rpc.New(url)
	epoch, err := client.GetEpochInfo(ctx, commitment)
	if err != nil {
		return nil, err
	}
	if epoch == nil {
		return nil, fmt.Errorf("epoch unavailable")
	}
	slot, account, err := readBinaryVoteAccount(ctx, client, key, commitment)
	if err != nil {
		return nil, err
	}
	current, err := client.GetEpochInfo(ctx, commitment)
	if err != nil {
		return nil, err
	}
	if current == nil || current.Epoch != epoch.Epoch || current.AbsoluteSlot < slot {
		return nil, fmt.Errorf("epoch changed or account context is inconsistent")
	}
	result := &VoteAccountInspection{VoteAccount: pubkey, ContextSlot: slot, Epoch: current.Epoch, NodePubkey: account.State.NodePubkey.String(), LastVote: account.State.LastVote, RootSlot: account.State.RootSlot}
	var selected bool
	var voterEpoch uint64
	for _, voter := range account.Voters {
		if voter.Epoch <= current.Epoch && (!selected || voter.Epoch > voterEpoch) {
			result.AuthorizedVoter = voter.Pubkey.String()
			voterEpoch = voter.Epoch
			selected = true
		}
	}
	if !selected {
		return nil, fmt.Errorf("vote account has no current authorized voter")
	}
	if account.BLS != nil {
		result.BLSPubkeyCompressed = base58.Encode(account.BLS[:])
	}
	return result, nil
}
