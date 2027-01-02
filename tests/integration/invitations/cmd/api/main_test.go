package main

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestCommandRejectsBadConfiguration(t *testing.T) {
	if os.Getenv("INVITATIONS_API_TEST_EXEC") == "1" {
		if cfg := os.Getenv("INVITATIONS_API_TEST_CONFIG"); cfg != "" {
			os.Args = []string{"invitations", "-f", cfg}
		} else {
			os.Args = []string{"invitations"}
		}
		main()
		return
	}
	dir := t.TempDir()
	settings, err := os.ReadFile("invitations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	badDB := strings.Replace(string(settings), "Database: invitations", "Database: other", 1)
	if err := os.WriteFile(dir+"/wrong.yaml", []byte(badDB), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		config string
		cause  string
	}{
		{"missingFlag", "", "configuration_invalid component=config field=-f reason=required"},
		{"wrongDatabase", dir + "/wrong.yaml", "configuration_invalid component=postgres field=Database reason=conflict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCommandRejectsBadConfiguration$")
			cmd.Env = append(os.Environ(), "INVITATIONS_API_TEST_EXEC=1", "INVITATIONS_API_TEST_CONFIG="+tc.config)
			output, err := cmd.CombinedOutput()
			exit, ok := errors.AsType[*exec.ExitError](err)
			if !ok || exit.ExitCode() != 1 || string(output) != "invitations phase=startup outcome=failed cause="+tc.cause+"\n" {
				t.Fatalf("expected exit 1 and only the safe startup diagnostic %q, got %q", tc.cause, output)
			}
		})
	}
}
