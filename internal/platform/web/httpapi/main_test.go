package httpapi_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/httpapi"
)

func TestMainValidatesBeforeMount(t *testing.T) {
	if file := os.Getenv("HTTPAPI_TEST_CONFIG"); file != "" {
		os.Args = []string{"counter"}
		mount := func(mux *http.ServeMux, cfg service.LocalConfig) {
			mux.HandleFunc("GET /count", func(http.ResponseWriter, *http.Request) {})
			if _, err := fmt.Fprintln(os.Stdout, "mounted", cfg.Profile, cfg.TimeoutMillis, cfg.MaxBytes, cfg.MaxConcurrent); err != nil {
				t.Fatal(err)
			}
		}
		switch os.Getenv("HTTPAPI_TEST_MOUNT") {
		case "missing":
			mount = nil
		case "conflict":
			mount = func(mux *http.ServeMux, _ service.LocalConfig) {
				mux.Handle("GET /private-canary", http.NotFoundHandler())
				mux.Handle("GET /private-canary", http.NotFoundHandler())
			}
		}
		httpapi.Main("counter", file, mount)
		return
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	for _, tc := range []struct {
		name    string
		profile string
		mount   string
		want    string
	}{
		{"configured", "local", "", "mounted local 750 1024 3\ncounter listen_failed\n"},
		{"invalidProfile", "private-canary", "", "counter configuration_invalid component=server field=Profile reason=invalid\n"},
		{"missingMount", "local", "missing", "counter assembly_invalid\n"},
		{"conflictingRoutes", "local", "conflict", "counter assembly_failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "counter.yaml")
			cfg := fmt.Sprintf("Profile: %s\nListenOn: %s\nTimeoutMillis: 750\nMaxBytes: 1024\nMaxConcurrent: 3\n", tc.profile, listener.Addr())
			if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainValidatesBeforeMount$")
			cmd.Env = append(os.Environ(), "HTTPAPI_TEST_CONFIG="+file, "HTTPAPI_TEST_MOUNT="+tc.mount)
			output, err := cmd.CombinedOutput()
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || string(output) != tc.want {
				t.Fatalf("got %v %q, want exit 1 and %q", err, output, tc.want)
			}
		})
	}
}
