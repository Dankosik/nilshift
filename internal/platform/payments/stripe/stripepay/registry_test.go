package stripepay_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestSettlementChecksAccessBeforePublication(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	pool := &pgxpool.Pool{}
	plan := payworker.EventsSettlement(payworker.Publication{})
	registry, settle, err := stripepay.Settlement(ctx, pool, "acct_shop", plan, nil)
	if registry != nil || settle != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled settlement returned registry=%v recorder=%v err=%v", registry, settle != nil, err)
	}
}

func TestPrepareStripeTrustBeforeDatabase(t *testing.T) {
	if os.Getenv("TEST_EMPTY_STRIPE_TRUST") != "1" {
		dir := t.TempDir()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPrepareStripeTrustBeforeDatabase$")
		cmd.Env = append(os.Environ(), "TEST_EMPTY_STRIPE_TRUST=1", "SSL_CERT_FILE="+filepath.Join(dir, "missing"), "SSL_CERT_DIR="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("trust preparation: %v\n%s", err, out)
		}
		return
	}
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte("rk_test_valid"), 0o600); err != nil {
		t.Fatal(err)
	}
	plan := payworker.LocalSettlement()
	_, writeErr := stripepay.WorkerCommand(plan, nil).Prepare(t.Context(), stripepay.WorkerConfig{AccountID: "acct_shop", WriteKeyFile: key}, nil)
	_, readErr := stripepay.ReconcileCommand(plan, nil).Prepare(t.Context(), stripepay.ReconcileConfig{AccountID: "acct_shop", ReadKeyFile: key}, nil)
	if !errors.Is(writeErr, tlsroots.ErrInvalid) || !errors.Is(readErr, tlsroots.ErrInvalid) {
		t.Fatalf("empty system trust: write=%v read=%v", writeErr, readErr)
	}
}

func TestPrepareRestrictedKeysBeforeDatabase(t *testing.T) {
	file := filepath.Join(t.TempDir(), "credential")
	transport := &http.Transport{}
	writer := stripepay.WorkerCommand(payworker.LocalSettlement(), transport)
	reader := stripepay.ReconcileCommand(payworker.LocalSettlement(), transport)
	execute := stripepay.WorkerConfig{AccountID: "acct_shop", WriteKeyFile: file}
	inquire := stripepay.ReconcileConfig{AccountID: "acct_shop", ReadKeyFile: file}
	for _, key := range []string{"rk_test_valid", "rk_live_denied", "sk_test_excessive"} {
		if err := os.WriteFile(file, []byte(key), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, check := range []struct {
			name    string
			prepare func(context.Context) (jobs.Assemble, error)
		}{
			{"writer", func(ctx context.Context) (jobs.Assemble, error) { return writer.Prepare(ctx, execute, nil) }},
			{"reconcile", func(ctx context.Context) (jobs.Assemble, error) { return reader.Prepare(ctx, inquire, nil) }},
		} {
			t.Run(key+"/"+check.name, func(t *testing.T) {
				assemble, err := check.prepare(t.Context())
				if key == "rk_test_valid" {
					if err != nil || assemble == nil {
						t.Fatalf("expected prepared assembly: %v", err)
					}
				} else if assemble != nil || !errors.Is(err, stripe.ErrConfig) {
					t.Errorf("wrong preparation result: %v", err)
				}
			})
		}
	}
}

func TestReaderCommandRequiresRegistration(t *testing.T) {
	t.Parallel()
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte("rk_test_valid"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := stripepay.ReaderCommand(payworker.LocalSettlement(), &http.Transport{}, nil, nil)
	assemble, err := cmd.Prepare(t.Context(), stripepay.ReconcileConfig{AccountID: "acct_shop", ReadKeyFile: key}, nil)
	if assemble != nil || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil register callback: assemble=%v err=%v, want jobs.ErrRegistry", assemble != nil, err)
	}
}
