package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestInvalidRPCBeforePostgres(t *testing.T) {
	if file := os.Getenv("MAIL_SOURCE_TEST_FILE"); file != "" {
		os.Args = []string{"mail-source", "-f", file}
		main()
		return
	}
	file := filepath.Join(t.TempDir(), "private-path.yaml")
	data, err := os.ReadFile("source.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ old, new, want string }{
		{"TimeoutMillis: 2000", "TimeoutMillis: 0", "component=server field=TimeoutMillis reason=conflict"},
		{"mail-worker.backend.internal", "private.*.example", "component=rpc field=AllowedPeers reason=invalid"},
		{"/config/rpc_ca.crt", file + ".missing", "component=rpc field=CAFile reason=unreadable"},
	} {
		body := strings.Replace(string(data), tc.old, tc.new, 1)
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestInvalidRPCBeforePostgres$")
		cmd.Env = append(os.Environ(), "MAIL_SOURCE_TEST_FILE="+file)
		out, err := cmd.CombinedOutput()
		want := "invitations phase=startup outcome=failed cause=configuration_invalid " + tc.want + "\n"
		if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || string(out) != want {
			t.Fatalf("startup = %v %q; want %q", err, out, want)
		}
	}
}
