package stripepay_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/jobs"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/stripenotice"
	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestSettlementChecksAccessBeforePublication(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	pool := postgrestest.ClosedPool(t)
	publish := func() payworker.Publication {
		t.Fatal("publication factory called before Stripe access checks passed")
		return payworker.Publication{}
	}
	registry, settle, err := stripepay.Settlement(ctx, pool, "acct_shop", publish, nil)
	if registry != nil || settle != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled settlement returned registry=%v recorder=%v err=%v", registry, settle != nil, err)
	}
}

func TestPrepareRestrictedKeysBeforeDatabase(t *testing.T) {
	file := filepath.Join(t.TempDir(), "credential")
	writer := stripepay.WorkerCommand(nil)
	reader := stripepay.ReconcileCommand(nil)
	notice := stripenotice.Command(nil)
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
			{"notice", func(ctx context.Context) (jobs.Assemble, error) { return notice.Prepare(ctx, inquire, nil) }},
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
