package pgpeer_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/pgpeer"
)

func TestMainConfigReportsFailure(t *testing.T) {
	type config struct {
		Failure string `yaml:"Failure"`
	}
	if file := os.Getenv("PGPEER_TEST_CONFIG"); file != "" {
		os.Args = []string{"schedule", "-f", file}
		pgpeer.MainConfig("unused.yaml", "schedule", func(_ context.Context, c config) error {
			switch c.Failure {
			case "startup":
				return &proc.StartupError{Primary: peer.ErrServe, Cleanup: proc.ErrDrain}
			case "shutdown":
				return errors.Join(peer.ErrServe, proc.ErrCleanup, peer.ErrDrainTimeout)
			case "serve":
				return errors.Join(peer.ErrServe, errors.New("private-canary"))
			default:
				t.Fatalf("unexpected failure %q", c.Failure)
				return nil
			}
		})
		return
	}

	for _, tc := range []struct{ name, stderr string }{
		{"startup", "schedule phase=startup outcome=failed cause=serve_failed cleanup=resource_drain_failed\n"},
		{"shutdown", "schedule phase=shutdown outcome=failed cause=rpc_drain_timeout\n"},
		{"serve", "schedule phase=serve outcome=failed cause=serve_failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "schedule.yaml")
			if err := os.WriteFile(file, []byte("Failure: "+tc.name+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainConfigReportsFailure$")
			cmd.Env = append(os.Environ(), "PGPEER_TEST_CONFIG="+file)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, err := cmd.Output()
			exit, ok := errors.AsType[*exec.ExitError](err)
			if !ok || exit.ExitCode() != 1 || stderr.String() != tc.stderr || len(stdout) != 0 {
				t.Fatalf("got %v, stdout %q and stderr %q, want exit 1, empty stdout, and stderr %q", err, stdout, &stderr, tc.stderr)
			}
		})
	}
}
