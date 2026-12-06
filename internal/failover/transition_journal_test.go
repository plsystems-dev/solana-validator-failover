package failover

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJournalDoesNotAcknowledgeAnotherValidatorGeneration(t *testing.T) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	require.NoError(t, err)
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", os.Getpid()))
	require.NoError(t, err)
	fields := strings.Fields(string(raw)[strings.LastIndexByte(string(raw), ')')+1:])
	record := map[string]any{"schema": 2, "phase": "prepared", "validator": map[string]any{
		"pid": os.Getpid(), "boot_id": strings.TrimSpace(string(boot)), "start_ticks": fields[19],
	}}
	path := filepath.Join(t.TempDir(), "transition")
	data, err := json.Marshal(record)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0600))
	fd, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer fd.Close()
	journal, err := OpenTransitionJournal(int(fd.Fd()))
	require.NoError(t, err)
	require.NoError(t, journal.Mark("identity-started"))
	journal.record["validator"].(map[string]any)["start_ticks"] = "different-process"
	require.ErrorContains(t, journal.Mark("activated"), "generation changed")
	actual, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(actual, &record))
	require.Equal(t, "identity-started", record["phase"], "unacknowledged mutation must remain guarded")
}
