package failover

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// TransitionJournal is a root-created record opened by systemd before dropping
// privileges. The process receives the already-open descriptor, never permission
// to replace/delete the marker or to write elsewhere in the root state directory.
type TransitionJournal struct {
	file   *os.File
	record map[string]any
}

func OpenTransitionJournal(fd int) (*TransitionJournal, error) {
	if fd < 3 {
		return nil, fmt.Errorf("invalid transition journal descriptor")
	}
	file := os.NewFile(uintptr(fd), "planned-transition")
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > 16384 {
		return nil, fmt.Errorf("invalid transition journal file")
	}
	data, err := io.ReadAll(io.LimitReader(file, 16385))
	if err != nil {
		return nil, err
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	if record["schema"] != float64(2) || record["phase"] != "prepared" {
		return nil, fmt.Errorf("transition journal is not prepared")
	}
	syscall.CloseOnExec(fd)
	return &TransitionJournal{file: file, record: record}, nil
}

func (j *TransitionJournal) Close() error {
	if j == nil {
		return nil
	}
	return j.file.Close()
}

// Mark is called before an identity request, after its local acknowledgement,
// and at protocol completion. A partial write is deliberately unclassifiable:
// the root recovery helper retains inhibition until the ambiguity is fenced.
func (j *TransitionJournal) Mark(phase string) error {
	if j == nil {
		return nil
	}
	switch phase {
	case "identity-started", "demoted", "activated", "committed":
	default:
		return fmt.Errorf("invalid transition phase %q", phase)
	}
	if phase != "committed" {
		if err := j.checkGeneration(); err != nil {
			return err
		}
	}
	j.record["phase"] = phase
	data, err := json.Marshal(j.record)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err := j.file.WriteAt(data, 0); err != nil {
		return err
	}
	if err := j.file.Truncate(int64(len(data))); err != nil {
		return err
	}
	return j.file.Sync()
}

// A service restart between preparation and the admin request must not attach an
// acknowledgement to the wrong process. Checking /proc adds no external RPC to
// the demotion-to-activation path. A failed check after the command deliberately
// leaves identity-started for the root recovery helper to fence or reconcile.
func (j *TransitionJournal) checkGeneration() error {
	expected, ok := j.record["validator"].(map[string]any)
	if !ok {
		return fmt.Errorf("missing validator process generation")
	}
	pid, ok := expected["pid"].(float64)
	if !ok || pid <= 0 || pid != float64(int(pid)) {
		return fmt.Errorf("invalid validator PID")
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return err
	}
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(int(pid)) + "/stat")
	if err != nil {
		return fmt.Errorf("validator process changed: %w", err)
	}
	end := strings.LastIndexByte(string(raw), ')')
	if end < 0 {
		return fmt.Errorf("invalid validator process stat")
	}
	fields := strings.Fields(string(raw)[end+1:])
	if len(fields) < 20 || fields[0] == "Z" || fields[19] != expected["start_ticks"] || strings.TrimSpace(string(boot)) != expected["boot_id"] {
		return fmt.Errorf("validator process generation changed")
	}
	return nil
}

func (j *TransitionJournal) BeginIdentity(target string) error {
	if j != nil && j.record["target_identity"] != target {
		return fmt.Errorf("planned identity target no longer matches prepared operation")
	}
	return j.Mark("identity-started")
}
