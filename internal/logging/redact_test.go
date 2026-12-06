package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/charmbracelet/log"
	"github.com/stretchr/testify/require"
	"os"
	"strings"
	"testing"
)

func TestRedactCredentialLocationsAndKeepFailureReason(t *testing.T) {
	message := `Post "https://rpc-user:rpc-password@rpc.example:443/path-secret?api-key=query-secret&second=other-secret": HTTP429 Connection rate limits exceeded`
	redacted := Redact(message)
	for _, secret := range []string{"rpc-user", "rpc-password", "path-secret", "query-secret", "other-secret"} {
		require.NotContains(t, redacted, secret)
	}
	require.Contains(t, redacted, "https://rpc.example:443/[redacted]")
	require.Contains(t, redacted, "HTTP429 Connection rate limits exceeded")
	require.NotContains(t, Redact("wss://user:password@rpc.example/path-secret?key=query-secret"), "secret")
	require.Equal(t, "parse [redacted endpoint] failed", Redact("parse https://user:password@%invalid/path-secret failed"))
}

func TestRedactingWriterHandlesFragmentedURLs(t *testing.T) {
	var output bytes.Buffer
	writer := NewRedactingWriter(&output)
	for _, fragment := range []string{"Error: Post https://user:", "password@rpc.example/path-", "secret?key=query-secret", ": HTTP429 retry\n"} {
		n, err := writer.Write([]byte(fragment))
		require.NoError(t, err)
		require.Equal(t, len(fragment), n)
	}
	require.NotContains(t, output.String(), "password")
	require.NotContains(t, output.String(), "secret")
	require.Contains(t, output.String(), "HTTP429 retry")
	require.Contains(t, output.String(), "rpc.example")
}

func TestEarlyComponentLoggersRedactAllConfiguredFormats(t *testing.T) {
	t.Cleanup(func() { log.SetOutput(NewRedactingWriter(os.Stderr)); Configure("info", "text", "") })
	for _, format := range []string{"text", "logfmt", "json"} {
		t.Run(format, func(t *testing.T) {
			var output bytes.Buffer
			log.SetOutput(NewRedactingWriter(&output))
			Configure("debug", format, "")
			component := New("early-component")
			// Both an error stringer and structured URL pass through the same boundary,
			// including JSON's escaped ampersand before a second credential parameter.
			component.Error("request failed", "err", errors.New(`Post "https://user:password@rpc.example/path-secret?key=first-secret&second=second-secret": HTTP429`))
			component.Debug("request", "rpc_url", "https://rpc.example/path-secret?key=first-secret&second=second-secret")
			for _, secret := range []string{"password", "path-secret", "first-secret", "second-secret"} {
				require.NotContains(t, output.String(), secret)
			}
			require.Contains(t, output.String(), "HTTP429")
			if format == "json" {
				for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
					var record map[string]any
					require.NoError(t, json.Unmarshal([]byte(line), &record))
				}
			}
		})
	}
}

func TestOversizedDiagnosticCannotLeakAnUnframedCredentialTail(t *testing.T) {
	var output bytes.Buffer
	writer := NewRedactingWriter(&output)
	_, err := writer.Write([]byte("https://rpc.example/" + strings.Repeat("s", 70*1024)))
	require.NoError(t, err)
	require.LessOrEqual(t, len(writer.pending), 64*1024)
	_, err = writer.Write([]byte("secret-tail\nnext safe diagnostic\n"))
	require.NoError(t, err)
	require.Equal(t, "[oversized diagnostic omitted]\nnext safe diagnostic\n", output.String())
}
