package contract_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

func TestStandaloneCommand(t *testing.T) {
	t.Parallel()
	bin := build(t, "standalone")
	t.Run("bindFailure", func(t *testing.T) {
		t.Parallel()
		l := listen(t)
		defer l.Close()
		addr := l.Addr().String()
		file := filepath.Join(t.TempDir(), marker+".yaml")
		if err := os.WriteFile(file, configYAML("local", addr, ""), 0o600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, bin, "-f", file).CombinedOutput()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 || !bytes.Contains(out, []byte("shipping listen_failed")) ||
			bytes.Contains(out, []byte(addr)) || bytes.Contains(out, []byte(marker)) {
			t.Fatal("missing or unsafe standalone bind error")
		}
	})
	dir := t.TempDir()
	defaultFile := filepath.Join(dir, "examples", "http", "cmd", "api", "local.yaml")
	if err := os.MkdirAll(filepath.Dir(defaultFile), 0o700); err != nil {
		t.Fatal(err)
	}
	addr := address(t)
	if err := os.WriteFile(defaultFile, configYAML("local", addr, ""), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := probe.ProcessConfig{Dir: dir, Env: []string{}}
	p := startProcess(t, cfg, bin)
	checkStandaloneHTTP(t, addr, 4096)

	override := filepath.Join(dir, "override.yaml")
	customAddr := address(t)
	custom := "Profile: local\nListenOn: " + customAddr + "\nTimeoutMillis: 1000\nMaxBytes: 256\nMaxConcurrent: 1\n"
	if err := os.WriteFile(override, []byte(custom), 0o600); err != nil {
		t.Fatal(err)
	}
	other := startProcess(t, cfg, bin, "-f", override)
	checkStandaloneHTTP(t, customAddr, 256)

	invalid := filepath.Join(dir, marker+".yaml")
	if err := os.WriteFile(invalid, []byte(custom+marker+": private\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"invalidConfig", []string{"-f", invalid}, "reason=schema"},
		{"unknown", []string{"-" + marker}, "reason=invalid_flags"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, tc.args...)
			cmd.Dir = dir
			output, err := cmd.CombinedOutput()
			exitErr, ok := errors.AsType[*exec.ExitError](err)
			logs := string(output)
			if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 || logs != "shipping configuration_invalid component=config "+tc.want+"\n" ||
				strings.Contains(logs, marker) || strings.Contains(logs, addr) || strings.Contains(logs, customAddr) {
				t.Fatalf("expected a safe configuration refusal with exit status 1, got %v %q", err, logs)
			}
		})
	}
	p.signal(t)
	other.signal(t)
	p.wait(t)
	other.wait(t)
}

func checkStandaloneHTTP(t *testing.T, addr string, maxBytes int) {
	t.Helper()
	awaitReady(t, addr, 200)
	const input = `{"grams":1001}`
	full := input + strings.Repeat(" ", maxBytes-len(input))
	send(request(t, addr, "POST", "/v1/shipping", full)).check(t, 200, `{"cents":600}`)
	send(request(t, addr, "POST", "/v1/shipping", full+" ")).check(t, 413, "too_large")
	send(request(t, addr, "POST", "/v1/shipping", `{}`)).check(t, 400, "invalid_request")
}
