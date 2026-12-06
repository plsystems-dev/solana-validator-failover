package logging

import (
	"bytes"
	"io"
	"net/url"
	"regexp"
	"strings"
	"sync"
)

// Provider credentials may be in userinfo, the path, or any query parameter.
// Include JSON/logfmt escapes in the match so an escaped ampersand cannot leave
// the next credential parameter behind in a formatted error.
var endpointPattern = regexp.MustCompile(`(?i)(?:https?|wss?)://[^\x00-\x20\x7f"'<>]+`)

func Redact(message string) string {
	return endpointPattern.ReplaceAllStringFunc(message, func(raw string) string {
		// A formatted quoted URL ends with an escape before the closing quote.
		// Preserve it so redaction cannot break JSON/logfmt string syntax.
		address := strings.TrimRight(raw, `\`)
		escapes := raw[len(address):]
		endpoint, err := url.Parse(address)
		if err != nil || endpoint.Host == "" {
			return "[redacted endpoint]" + escapes
		}
		return endpoint.Scheme + "://" + endpoint.Host + "/[redacted]" + escapes
	})
}

// RedactingWriter accepts complete or fragmented diagnostic lines. Buffering
// one bounded line prevents a URL split across writes from revealing its tail.
// Logger and Cobra error records always terminate their lines.
type RedactingWriter struct {
	output  io.Writer
	mu      sync.Mutex
	pending []byte
	discard bool
}

func NewRedactingWriter(output io.Writer) *RedactingWriter {
	return &RedactingWriter{output: output}
}

func (writer *RedactingWriter) Write(data []byte) (int, error) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	original := len(data)
	for len(data) > 0 {
		end := bytes.IndexByte(data, '\n')
		complete := end >= 0
		if complete {
			end++
		} else {
			end = len(data)
		}
		if !writer.discard {
			if len(writer.pending)+end > 64*1024 {
				writer.pending = nil
				writer.discard = true
			} else {
				writer.pending = append(writer.pending, data[:end]...)
			}
		}
		data = data[end:]
		if !complete {
			continue
		}
		line := "[oversized diagnostic omitted]\n"
		if !writer.discard {
			line = Redact(string(writer.pending))
		}
		writer.pending = writer.pending[:0]
		writer.discard = false
		n, err := io.WriteString(writer.output, line)
		if err == nil && n != len(line) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return 0, err
		}
	}
	return original, nil
}
