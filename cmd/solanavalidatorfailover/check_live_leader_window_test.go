package solanavalidatorfailover

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestLiveLeaderCommandOnlyReadsConfiguredSchedule(t *testing.T) {
	const key = "11111111111111111111111111111111"
	for _, scenario := range []string{"safe", "safe-local-rpc", "recent-leader", "uncovered-epoch", "null-schedule", "changed-epoch", "wrong-identity", "short-minimum"} {
		t.Run(scenario, func(t *testing.T) {
			var calls, epochs atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					ID     any               `json:"id"`
					Method string            `json:"method"`
					Params []json.RawMessage `json:"params"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
				calls.Add(1)
				var result any
				switch request.Method {
				case "getEpochInfo":
					n := epochs.Add(1)
					slot := uint64(1000)
					if scenario == "uncovered-epoch" {
						slot = 10
					}
					epoch, index := uint64(1), slot
					if scenario == "changed-epoch" && n == 2 {
						epoch = 2
						index = 0
						slot = 10000
					}
					result = map[string]any{"epoch": epoch, "absoluteSlot": slot, "slotIndex": index, "slotsInEpoch": 10000}
				case "getLeaderSchedule":
					require.Len(t, request.Params, 2)
					leaders := []uint64{}
					if scenario == "recent-leader" {
						leaders = []uint64{972}
					}
					result = map[string]any{key: leaders}
					if scenario == "null-schedule" {
						result = nil
					}
				default:
					t.Errorf("unexpected mutation/discovery request: %s", request.Method)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
			}))
			defer server.Close()
			dir := t.TempDir()
			marker := filepath.Join(dir, "must-not-run")
			minimum := "5m"
			if scenario == "short-minimum" {
				minimum = "38s"
			}
			localURL := "http://invalid.local:8899"
			if scenario == "safe-local-rpc" {
				localURL = server.URL
			}
			file := filepath.Join(dir, "config.yaml")
			text := fmt.Sprintf("validator:\n  client:\n    family: agave\n  bin: /nonexistent/validator\n  cluster_rpc_url: %q\n  cluster_rpc_requests_per_second: 1000\n  average_slot_duration: 200ms\n  rpc_address: %q\n  identities:\n    active: /nonexistent/private-key\n    active_pubkey: %q\n  failover:\n    max_slot_lag: 32\n    min_time_to_leader_slot: %s\n    set_identity_passive_cmd_template: touch %s\n", server.URL, localURL, key, minimum, marker)
			require.NoError(t, os.WriteFile(file, []byte(text), 0600))
			root := &cobra.Command{Use: "test", PersistentPreRunE: func(*cobra.Command, []string) error { t.Fatal("validator pre-run must not execute"); return nil }}
			root.AddCommand(newCheckLiveLeaderWindowCommand())
			expected := key
			if scenario == "wrong-identity" {
				expected = "Vote111111111111111111111111111111111111111"
			}
			var out bytes.Buffer
			root.SetOut(&out)
			root.SetErr(&out)
			root.SetArgs([]string{"check-live-leader-window", "--config", file, "--identity", expected})
			err := root.Execute()
			if scenario == "safe" || scenario == "safe-local-rpc" {
				require.NoError(t, err)
				require.Contains(t, out.String(), "safe live leader window")
			} else {
				require.Error(t, err)
			}
			if scenario == "wrong-identity" || scenario == "short-minimum" {
				require.Zero(t, calls.Load())
			} else {
				require.GreaterOrEqual(t, calls.Load(), int32(2))
				require.LessOrEqual(t, calls.Load(), int32(3))
			}
			require.NoFileExists(t, marker)
			got, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Equal(t, text, string(got))
		})
	}
}
