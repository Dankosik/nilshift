package oteltest_test

import (
	"bytes"
	"log"
	"log/slog"
	"strings"
	"testing"

	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestCaptureRestoresBothLoggers(t *testing.T) {
	writer, flags, logger := log.Writer(), log.Flags(), slog.Default()
	t.Cleanup(func() {
		log.SetOutput(writer) //nolint:forbidigo // restores standard log output after regression test
		log.SetFlags(flags)   //nolint:forbidigo // restores standard log flags after regression test
	})
	var after bytes.Buffer
	log.SetOutput(&after)        //nolint:forbidigo // verifies standard log output survives CaptureLogs
	log.SetFlags(log.Lshortfile) //nolint:forbidigo // verifies standard log flags survive CaptureLogs
	t.Run("capture", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		slog.Info("inside")
		if !strings.Contains(logs.String(), `"msg":"inside"`) {
			t.Fatal("missing captured event")
		}
	})
	log.Print("outside") //nolint:forbidigo // verifies standard log writes to restored writer
	if slog.Default() != logger || log.Flags() != log.Lshortfile || !strings.Contains(after.String(), "outside") {
		t.Fatal("capture changed the next test's logging")
	}
}
