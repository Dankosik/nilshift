package oteltest

import (
	"bytes"
	"io"
	"log"
	"log/slog"
	"sync"
	"testing"

	"example.com/backend/internal/platform/telemetry/correlation"
)

// LogBuffer is a concurrency-safe byte buffer implementing io.Writer for
// capturing structured log output in tests.
type LogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p to the buffer under a lock.
func (b *LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Bytes returns a cloned copy of the buffered bytes safe from concurrent writes.
func (b *LogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

// String returns a snapshot of the buffered log output.
func (b *LogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Reset discards all buffered bytes.
func (b *LogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// CaptureLogs installs a new LogBuffer as the default correlation slog output
// via SetLogOutput and returns it.
func CaptureLogs(t testing.TB) *LogBuffer {
	t.Helper()
	buf := new(LogBuffer)
	SetLogOutput(t, buf)
	return buf
}

// SetLogOutput installs correlation.NewLogger(w) as slog.Default and restores
// both slog.Default and standard log output and flags in t.Cleanup.
func SetLogOutput(t testing.TB, w io.Writer) {
	t.Helper()
	prev := slog.Default()
	writer, flags := log.Writer(), log.Flags()
	slog.SetDefault(correlation.NewLogger(w))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(writer) //nolint:forbidigo // slog.SetDefault mutates standard log output
		log.SetFlags(flags)   //nolint:forbidigo // slog.SetDefault mutates standard log flags
	})
}
