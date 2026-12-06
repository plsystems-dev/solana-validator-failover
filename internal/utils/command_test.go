package utils

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIdentityCommandDeadlineKillsDelayedDescendant(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "late-identity-command")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := RunCommand(RunCommandParams{Context: ctx, CommandSlice: []string{"/bin/sh", "-c", "(sleep 0.3; echo unsafe > \"$1\") & wait", "test", marker}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline, got %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("descendant survived cancellation: %v", err)
	}
}

func TestIdentityCommandRejectsUnfinishedQuoteWithoutExecuting(t *testing.T) {
	if err := RunIdentityCommand("sh -c 'echo broken", false, false); err == nil {
		t.Fatal("invalid command accepted")
	}
}

func TestCommandOutputKeepsDiagnosticTail(t *testing.T) {
	output := &commandOutput{}
	_, _ = output.Write([]byte(strings.Repeat("x", 100000)))
	_, _ = output.Write([]byte("last failure"))
	if len(output.tail) != 16384 || !strings.HasSuffix(string(output.tail), "last failure") {
		t.Fatalf("incorrect bounded output: size=%d", len(output.tail))
	}
}
