package stripepay_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestPrepareRestrictedKeysBeforeDatabase(t *testing.T) {
	file := filepath.Join(t.TempDir(), "credential")
	writer := stripepay.WorkerCommand(nil)
	reader := stripepay.ReconcileCommand(nil)
	execute := stripepay.WorkerConfig{AccountID: "acct_shop", WriteKeyFile: file}
	inquire := stripepay.ReconcileConfig{AccountID: "acct_shop", ReadKeyFile: file}
	for _, key := range []string{"rk_live_denied", "sk_test_excessive", "rk_test_valid"} {
		if err := os.WriteFile(file, []byte(key), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, err := range []error{writer.Prepare(t.Context(), &execute, nil), reader.Prepare(t.Context(), &inquire, nil)} {
			if key == "rk_test_valid" {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, stripe.ErrConfig) {
				t.Errorf("wrong preparation error: %v", err)
			}
		}
	}
}
