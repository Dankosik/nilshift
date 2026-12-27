package resendpost_test

import (
	"encoding/base64"
	"os"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/resendpost"
)

func TestRotationRequiresEverySigningKeyBeforeIntake(t *testing.T) {
	dir := t.TempDir()
	put := func(name, value string) string {
		path := dir + "/" + name
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	source := resendhook.Source{SourceID: "rentals:test", RecipientKeyFiles: map[string]string{"active": put("recipient", strings.Repeat("x", 32))}}
	keys := []string{put("old", "whsec_"+base64.StdEncoding.EncodeToString([]byte("previous-key"))), dir + "/private-signing-key"}
	sub, err := resendpost.Prepare(source, keys)
	detail, ok := configerr.Details(err)
	if sub != nil || !ok || detail.Field != "SigningSecretFiles" || detail.Reason != "unreadable" || strings.Contains(err.Error(), dir) {
		t.Fatalf("missing key reported as %+v", detail)
	}
	put("private-signing-key", "whsec_"+base64.StdEncoding.EncodeToString([]byte("replacement-key")))
	if sub, err := resendpost.Prepare(source, keys); err != nil || sub == nil {
		t.Fatalf("prepared rotation: %v", err)
	}
}
