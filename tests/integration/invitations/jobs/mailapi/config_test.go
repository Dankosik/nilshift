package mailapi_test

import (
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/integration/invitations/internal/app"
)

func TestResendConfig(t *testing.T) {
	raw, err := os.ReadFile("../../cmd/api/invitations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		field string
		valid bool
	}{
		{"", true},
		{"ResendDisabled: false", true},
		{"ResendDisabled: true", true},
		{"ResendDisabled:", false},
		{"ResendDisabled: null", false},
		{"ResendDisabled: ~", false},
		{`ResendDisabled: "false"`, false},
		{`ResendDisabled: "off"`, false},
		{"ResendDisabled: off", false},
		{"ResendDisabled: 0", false},
		{"ResendDisabled: []", false},
		{"ResendDisabled: {}", false},
		{"ResendDisable: true", false},
	} {
		file := filepath.Join(t.TempDir(), "invitations.yaml")
		if err := os.WriteFile(file, []byte(string(raw)+"\n"+tc.field+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := service.Load[app.MailConfig](file); (err == nil) != tc.valid {
			t.Errorf("jobs config with %q: err=%v, want valid=%t", tc.field, err, tc.valid)
		}
	}
}
