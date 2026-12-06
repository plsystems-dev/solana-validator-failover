package utils

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/charmbracelet/log"
)

type RunCommandParams struct {
	Context      context.Context
	CommandSlice []string
	DryRun       bool
	LogDebug     bool
}

// RunCommand bounds command execution and captured output. The managed wrapper
// also owns the complete operation in a systemd control group, including sudo
// children that cannot be killed by the unprivileged command runner.
func RunCommand(params RunCommandParams) error {
	if len(params.CommandSlice) == 0 {
		return fmt.Errorf("command is empty")
	}
	if params.DryRun {
		log.Debugf("dry run: %s", strings.Join(params.CommandSlice, " "))
		return nil
	}
	ctx := params.Context
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if params.LogDebug {
		log.Debug("running command", "command", strings.Join(params.CommandSlice, " "))
	}
	cmd := exec.CommandContext(ctx, params.CommandSlice[0], params.CommandSlice[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if err == syscall.ESRCH {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = time.Second
	output := &commandOutput{}
	cmd.Stdout, cmd.Stderr = output, output
	err := cmd.Run()
	// One-shot identity commands have no legitimate background children.
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		log.Error("command failed", "output", string(output.tail), "err", err)
		return fmt.Errorf("identity command: %w", err)
	}
	log.Debugf("output: %s", output.tail)
	return nil
}

// Keep the most recent diagnostic output without letting a noisy subprocess
// allocate unbounded memory. os/exec serializes writes to this shared writer.
type commandOutput struct{ tail []byte }

func (b *commandOutput) Write(p []byte) (int, error) {
	const limit = 16 * 1024
	n := len(p)
	if n >= limit {
		b.tail = append(b.tail[:0], p[n-limit:]...)
		return n, nil
	}
	if len(b.tail)+n > limit {
		b.tail = b.tail[len(b.tail)+n-limit:]
	}
	b.tail = append(b.tail, p...)
	return n, nil
}
