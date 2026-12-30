package main

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestCommandRejectsBadConfiguration(t *testing.T) {
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", dir+"/invitations", ".").CombinedOutput(); err != nil {
		t.Fatalf("build Invitations: %v\n%s", err, out)
	}
	settings, err := os.ReadFile("invitations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	badDB := strings.Replace(string(settings), "Database: invitations", "Database: other", 1)
	if err := os.WriteFile(dir+"/wrong.yaml", []byte(badDB), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		args  []string
		cause string
	}{
		{"missingFlag", nil, "configuration_invalid component=config field=-f reason=required"},
		{"wrongDatabase", []string{"-f", dir + "/wrong.yaml"}, "configuration_invalid component=postgres field=Database reason=conflict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output, err := exec.CommandContext(t.Context(), dir+"/invitations", tc.args...).CombinedOutput()
			exit, ok := errors.AsType[*exec.ExitError](err)
			if !ok || exit.ExitCode() != 1 || string(output) != "invitations phase=startup outcome=failed cause="+tc.cause+"\n" {
				t.Fatalf("expected exit 1 and only the safe startup diagnostic %q, got %q", tc.cause, output)
			}
		})
	}
}
