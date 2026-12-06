package failover

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"bytes"
	bin "github.com/gagliardetto/binary"
	"github.com/sol-strategies/solana-validator-failover/internal/identities"
	"github.com/sol-strategies/solana-validator-failover/internal/solana"
	"github.com/sol-strategies/solana-validator-failover/pkg/constants"
	solanago "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/programs/vote"
	"github.com/stretchr/testify/require"
)

// These tests run both peers over actual local QUIC and standard JSON RPC.
// Validator commands model each client's history naming and identity changes;
// they do not establish real validator interoperability.
func TestHandoffProtocol(t *testing.T) {
	for _, source := range []string{"agave", "jito-solana", "firedancer"} {
		for _, destination := range []string{"agave", "jito-solana", "firedancer"} {
			t.Run(source+"_to_"+destination, func(t *testing.T) { runHandoff(t, source, destination, "confirmed") })
		}
	}
	for _, pair := range [][2]string{{"agave", "firedancer"}, {"firedancer", "agave"}} {
		t.Run("rpc-outage-in-gap/"+pair[0]+"_to_"+pair[1], func(t *testing.T) { runHandoff(t, pair[0], pair[1], "rpc-outage-in-gap") })
		t.Run("local-observer-public-outage/"+pair[0]+"_to_"+pair[1], func(t *testing.T) { runHandoff(t, pair[0], pair[1], "local-observer-public-outage") })
	}
	for _, mode := range []string{"disabled", "timeout", "dry-run", "malformed", "activation-failed", "stale-history", "managed-monitor-outage", "dry-source-to-real-destination", "real-source-to-dry-destination"} {
		t.Run(mode, func(t *testing.T) { runHandoff(t, "firedancer", "firedancer", mode) })
	}
}

func runHandoff(t *testing.T, sourceFamily, destinationFamily, mode string) {
	t.Helper()
	dir := t.TempDir()
	votes := make([]uint64, 5000)
	for i := range votes {
		votes[i] = uint64(i + 1)
	}
	data, active := signedHistory(t, votes, 1)
	passive := [2]string{solanago.NewWallet().PublicKey().String(), solanago.NewWallet().PublicKey().String()}
	roleFiles := [2]string{filepath.Join(dir, "source-role"), filepath.Join(dir, "destination-role")}
	require.NoError(t, os.WriteFile(roleFiles[0], []byte(active), 0600))
	require.NoError(t, os.WriteFile(roleFiles[1], []byte(passive[1]), 0600))
	var slot atomic.Uint64
	slot.Store(10000)
	var voteCalls atomic.Int64
	var activationCalls atomic.Int64
	var gapNetworkCalls, demotedNanos, activatedNanos atomic.Int64
	var externalCalls atomic.Int64
	var rpcServer *httptest.Server
	rpcServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
			ID     json.RawMessage   `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		readRole := func(i int) string { b, _ := os.ReadFile(roleFiles[i]); return string(b) }
		if mode == "local-observer-public-outage" && r.URL.Query().Get("network") == "true" {
			externalCalls.Add(1)
			http.Error(w, "public RPC rate limited", 429)
			return
		}
		if mode == "rpc-outage-in-gap" && r.URL.Query().Get("network") == "true" && (readRole(0) == passive[0] || request.Method == "getSlot") && readRole(1) == passive[1] {
			gapNetworkCalls.Add(1)
			http.Error(w, "cluster RPC unavailable while neither node votes", http.StatusTooManyRequests)
			return
		}
		if mode == "managed-monitor-outage" && r.URL.Query().Get("network") == "true" && readRole(1) == active {
			http.Error(w, "cluster RPC failed after activation", http.StatusTooManyRequests)
			return
		}
		var result any
		switch request.Method {
		case "getVersion":
			result = map[string]any{"solana-core": "26.10.3", "feature-set": 0}
		case "getIdentity":
			i := 0
			if r.URL.Query().Get("node") == "destination" {
				i = 1
			}
			result = map[string]any{"identity": readRole(i)}
		case "getAccountInfo":
			var key string
			_ = json.Unmarshal(request.Params[0], &key)
			payload := []byte{1}
			if key == AlpenglowFeatureAccount {
				payload = make([]byte, 9)
				payload[0] = 1
			}
			result = map[string]any{"context": map[string]any{"slot": 100}, "value": map[string]any{"lamports": 1, "owner": "11111111111111111111111111111111", "data": []string{base64.StdEncoding.EncodeToString(payload), "base64"}, "executable": false, "rentEpoch": 0}}
		case "getAgGenesisCert":
			result = map[string]any{"block": map[string]any{"slot": 99}}
		case "getSlot":
			result = slot.Add(1)
		case "getEpochInfo":
			result = map[string]any{"epoch": 1, "absoluteSlot": slot.Load(), "slotIndex": 10, "slotsInEpoch": 432000, "blockHeight": 1}
		case "getLeaderSchedule":
			result = map[string]any{}
		case "getMultipleAccounts":
			last := slot.Add(1)
			state := vote.VoteStateVersions{Version: vote.VoteStateVersionV4, V4: &vote.VoteStateV4{
				NodePubkey: solanago.MustPublicKeyFromBase58(active), RootSlot: &last,
				AuthorizedVoters: vote.AuthorizedVoters{Voters: []vote.AuthorizedVoter{{Epoch: 1, Pubkey: solanago.MustPublicKeyFromBase58(active)}}},
				Votes:            []vote.LandedVote{{Lockout: vote.Lockout{Slot: last, ConfirmationCount: 1}}},
			}}
			var buffer bytes.Buffer
			require.NoError(t, state.MarshalWithEncoder(bin.NewBinEncoder(&buffer)))
			result = map[string]any{"context": map[string]any{"slot": last}, "value": []any{map[string]any{"lamports": 1, "owner": solanago.VoteProgramID.String(), "executable": false, "data": []string{base64.StdEncoding.EncodeToString(buffer.Bytes()), "base64"}}}}
		case "getVoteAccounts":
			if mode == "local-observer-public-outage" && ((r.URL.Query().Get("node") == "source" && sourceFamily == "firedancer") || (r.URL.Query().Get("node") == "destination" && destinationFamily == "firedancer")) {
				http.Error(w, "native method not implemented", 501)
				return
			}
			voteCalls.Add(1)
			last := slot.Add(1)
			if mode == "timeout" {
				last = 1
			}
			result = map[string]any{"current": []any{map[string]any{"votePubkey": active, "nodePubkey": active, "lastVote": last, "rootSlot": last, "epochVoteAccount": true, "activatedStake": 1000000, "commission": 0, "epochCredits": []any{}}}, "delinquent": []any{}}
		case "getClusterNodes":
			nodes := []any{}
			for i, ip := range []string{"127.0.0.1", "127.0.0.2"} {
				nodes = append(nodes, map[string]any{"pubkey": readRole(i), "gossip": ip + ":8001", "version": "26.10.3"})
			}
			result = nodes
		default:
			t.Errorf("unexpected RPC method %s", request.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
	}))
	defer rpcServer.Close()
	// The command server models identity changes and native export/import semantics.
	commandServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := 0
		if r.URL.Query().Get("node") == "destination" {
			i = 1
		}
		activationCalls.Add(1)
		if i == 0 {
			demotedNanos.Store(time.Now().UnixNano())
		} else {
			activatedNanos.Store(time.Now().UnixNano())
		}
		_ = os.WriteFile(roleFiles[i], []byte(r.URL.Query().Get("identity")), 0600)
		w.WriteHeader(200)
	}))
	defer commandServer.Close()
	var journals [2]*TransitionJournal
	var infos [2]*NodeInfo
	for i, family := range []string{sourceFamily, destinationFamily} {
		nodeDir := filepath.Join(dir, fmt.Sprint(i))
		require.NoError(t, os.MkdirAll(nodeDir, 0700))
		history := filepath.Join(nodeDir, "vote_history-"+active+".bin")
		require.NoError(t, os.WriteFile(history, data, 0600))
		if mode == "malformed" && i == 0 {
			require.NoError(t, os.WriteFile(history, []byte("invalid history"), 0600))
		}
		name := []string{"source", "destination"}[i]
		// All paths are temporary test paths; shell scripts are supplied as files.
		script := filepath.Join(nodeDir, "identity.sh")
		body := "#!/bin/sh\nset -eu\n"
		if mode == "managed-monitor-outage" || mode == "real-source-to-dry-destination" {
			journalPath := filepath.Join(nodeDir, "transition.json")
			bootID, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
			require.NoError(t, err)
			procStat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", os.Getpid()))
			require.NoError(t, err)
			startTicks := strings.Fields(string(procStat)[strings.LastIndexByte(string(procStat), ')')+1:])[19]
			journalTarget := active
			if i == 0 {
				journalTarget = passive[0]
			}
			journalData, err := json.Marshal(map[string]any{"target_identity": journalTarget, "schema": 2, "phase": "prepared", "operation_id": "test", "validator": map[string]any{"pid": os.Getpid(), "boot_id": strings.TrimSpace(string(bootID)), "start_ticks": startTicks}})
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(journalPath, journalData, 0600))
			journalFile, err := os.OpenFile(journalPath, os.O_RDWR, 0)
			require.NoError(t, err)
			journals[i], err = OpenTransitionJournal(int(journalFile.Fd()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = journalFile.Close() })
			body += fmt.Sprintf("grep -q '\"phase\":\"identity-started\"' %q\n", journalPath)
		}
		if i == 0 && family == "firedancer" {
			if mode == "stale-history" {
				// Model a failed rotation leaving the previous backup in place.
				require.NoError(t, os.WriteFile(history+".bak", data, 0600))
			} else {
				body += fmt.Sprintf("touch %q\nmv %q %q\n", history, history, history+".bak")
			}
		}
		if i == 1 {
			if mode == "activation-failed" {
				body += "exit 1\n"
			}
			body += "if [ \"${1:-}\" = --vote-history-file ]; then cp \"$2\" " + fmt.Sprintf("%q", history) + "; fi\n"
		}
		expected := active
		if i == 0 {
			expected = passive[0]
		}
		body += fmt.Sprintf("curl -fsS %q >/dev/null\n", commandServer.URL+"?node="+name+"&identity="+expected)
		require.NoError(t, os.WriteFile(script, []byte(body), 0700))
		command := script
		importPath := filepath.Join(nodeDir, "imports", "vote_history.bin")
		if i == 1 && family == "firedancer" {
			command += " --vote-history-file " + importPath
		}
		infos[i] = &NodeInfo{SolanaValidatorFailoverVersion: constants.AppVersion, Hostname: name, PublicIP: []string{"127.0.0.1", "127.0.0.2"}[i], ClientFamily: family, IsNativeFiredancer: family == "firedancer", ClientVersionRPC: "26.10.3", ClientVersion: "26.10.3", Consensus: ConsensusAlpenglow, ConsensusMode: ConsensusAlpenglow, ConsensusGenesisSlot: 99, VoteHistoryFile: history, VoteHistoryImportFile: importPath, SetIdentityCommand: command, SetIdentityCommandTemplate: command, SetIdentityActiveCommandTemplate: `true --vote-history-file {{ .VoteHistoryImportFile }}`, RPCAddress: rpcServer.URL + "?node=" + name, Identities: &identities.Identities{Active: &identities.Identity{PubKeyStr: active}, Passive: &identities.Identity{PubKeyStr: passive[i]}}}
	}
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := socket.LocalAddr().(*net.UDPAddr).Port
	require.NoError(t, socket.Close())
	enabled := mode != "disabled"
	observationURLs := [2]string{rpcServer.URL + "?network=true", rpcServer.URL + "?network=true"}
	if mode == "local-observer-public-outage" {
		for i := range infos {
			observationURLs[i] = infos[i].RPCAddress
			infos[i].VoteAccount = active
		}
	}
	server, err := NewServerFromConfig(ServerConfig{TransitionJournal: journals[1], DeferConfirmation: mode == "managed-monitor-outage", Port: port, PassiveNodeInfo: infos[1], SolanaRPCClient: solana.NewRPCClient(solana.NewClientParams{LocalRPCURL: infos[1].RPCAddress, ClusterRPCURL: observationURLs[1]}), RPCURL: infos[1].RPCAddress, AutoConfirm: true, IsDryRunFailover: mode == "dry-run" || mode == "real-source-to-dry-destination", HandoffTimeout: time.Second, HandoffPollInterval: time.Millisecond, MonitorConfig: MonitorConfig{Voting: VotingConfig{enabled, 50 * time.Millisecond, time.Millisecond}}})
	require.NoError(t, err)
	serverResult := make(chan error, 1)
	go func() { serverResult <- server.Start() }()
	client := newTestClient(solana.NewRPCClient(solana.NewClientParams{LocalRPCURL: infos[0].RPCAddress, ClusterRPCURL: observationURLs[0]}))
	client.requireDryRun = mode == "dry-source-to-real-destination"
	client.transitionJournal = journals[0]
	client.activeNodeInfo = infos[0]
	client.rpcURL = infos[0].RPCAddress
	client.serverAddress = fmt.Sprintf("127.0.0.1:%d", port)
	client.handoffTimeout = time.Second
	client.handoffPollInterval = time.Millisecond
	ctx, cancel := context.WithTimeout(client.ctx, 5*time.Second)
	defer cancel()
	client.ctx = ctx
	// Dial retry is bounded by the test context, without interactive spinners.
	require.Eventually(t, func() bool { return client.tryQUICConnection(client.ctx) == nil }, 5*time.Second, 10*time.Millisecond)
	t.Cleanup(func() { client.Conn.CloseWithError(0, "test complete"); client.cancel(); server.cancel() })
	clientErr := client.Start()
	var serverErr error
	select {
	case serverErr = <-serverResult:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not return its terminal result")
	}
	if mode == "timeout" || mode == "malformed" || mode == "activation-failed" || mode == "stale-history" || mode == "dry-source-to-real-destination" || mode == "real-source-to-dry-destination" {
		require.Error(t, clientErr)
		require.Error(t, serverErr)
	} else {
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
	}
	sourceRole, _ := os.ReadFile(roleFiles[0])
	destinationRole, _ := os.ReadFile(roleFiles[1])
	if mode == "dry-source-to-real-destination" {
		require.ErrorContains(t, clientErr, "dry run refused a real handover")
	}
	if mode == "real-source-to-dry-destination" {
		require.ErrorContains(t, clientErr, "real handover refused a dry-run destination")
	}
	if mode == "dry-run" || mode == "dry-source-to-real-destination" || mode == "real-source-to-dry-destination" {
		require.Equal(t, active, string(sourceRole))
		require.Equal(t, passive[1], string(destinationRole))
		require.Zero(t, activationCalls.Load())
	} else if mode != "malformed" {
		require.Equal(t, passive[0], string(sourceRole))
		if mode == "stale-history" {
			require.Equal(t, passive[1], string(destinationRole))
			require.ErrorContains(t, clientErr, "refusing stale vote history")
			require.ErrorContains(t, serverErr, "refusing stale vote history")
			require.True(t, server.failoverStream.message.TerminalAck)
		} else if mode != "activation-failed" {
			require.Equal(t, active, string(destinationRole))
		}
	}
	if mode == "timeout" {
		require.ErrorContains(t, clientErr, "voting unverified")
		require.ErrorContains(t, serverErr, "voting unverified")
	}
	if mode == "disabled" || mode == "dry-run" {
		require.Zero(t, voteCalls.Load())
	}
	if mode == "rpc-outage-in-gap" {
		require.Zero(t, gapNetworkCalls.Load(), "independent RPC must not delay activation after source demotion")
		require.Positive(t, demotedNanos.Load())
		require.Greater(t, activatedNanos.Load(), demotedNanos.Load())
		t.Logf("demotion-to-activation gap: %s; external RPC calls in gap: %d", time.Duration(activatedNanos.Load()-demotedNanos.Load()), gapNetworkCalls.Load())
	}
	if mode == "managed-monitor-outage" {
		require.Equal(t, "pending", server.failoverStream.message.Voting.Status)
		for i := range journals {
			bytes, err := os.ReadFile(filepath.Join(dir, fmt.Sprint(i), "transition.json"))
			require.NoError(t, err)
			var record map[string]any
			require.NoError(t, json.Unmarshal(bytes, &record))
			require.Equal(t, "committed", record["phase"])
			require.Equal(t, "test", record["operation_id"])
		}
		// The identity handoff has committed over QUIC; the independent monitor
		// may fail later without retroactively failing the mutation protocol.
		_, err := VerifyVoting(context.Background(), solana.NewRPCClient(solana.NewClientParams{LocalRPCURL: infos[1].RPCAddress, ClusterRPCURL: rpcServer.URL + "?network=true"}), active, active, 0, VotingConfig{true, 30 * time.Millisecond, time.Millisecond})
		require.Error(t, err)
		require.True(t, server.failoverStream.GetIsSuccessfullyCompleted())
	}
	if mode == "local-observer-public-outage" {
		require.Zero(t, externalCalls.Load(), "public RPC must not be consulted for a local-observer handover")
		require.Equal(t, "confirmed", server.failoverStream.message.Voting.Status)
		require.Positive(t, demotedNanos.Load())
		require.Greater(t, activatedNanos.Load(), demotedNanos.Load())
	}
	if mode == "confirmed" {
		require.Equal(t, "confirmed", server.failoverStream.message.Voting.Status)
	}
}

// A peer that never starts must not leave the voting source waiting forever.
func TestConnectionSetupHonorsHandoffDeadline(t *testing.T) {
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer socket.Close() // Bound UDP socket deliberately never speaks QUIC.
	client := newTestClient(solana.NewMockClient())
	defer client.cancel()
	client.serverAddress = socket.LocalAddr().String()
	client.handoffTimeout = 150 * time.Millisecond
	started := time.Now()
	err = client.connectToServer()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), time.Second)
	require.Nil(t, client.Conn)
}
