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

type LogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *LogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *LogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *LogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func CaptureLogs(t testing.TB) *LogBuffer {
	t.Helper()
	buf := new(LogBuffer)
	SetLogOutput(t, buf)
	return buf
}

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
