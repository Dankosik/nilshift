// Package stripepay implements test-mode Stripe payment execution, intent
// binding, read-only status retrieval, and reconciliation River workers on the
// paystripe database.
package stripepay

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/state"
	"example.com/backend/internal/platform/payments/stripe/maintenance"
	payworker "example.com/backend/internal/platform/payments/worker"
)

// StartupTimeout is the startup budget used by Stripe payment and reader worker commands.
const StartupTimeout = 10 * time.Second

// WorkerConfig configures the test-mode Stripe execution worker with an
// AccountID and rk_test_ WriteKeyFile.
type WorkerConfig struct {
	payworker.WorkerConfig `yaml:",inline"`
	AccountID              string `yaml:"AccountID"`
	WriteKeyFile           string `yaml:"WriteKeyFile"`
}

// ReconcileConfig configures read-only test-mode Stripe reconciliation or
// webhook-notice workers with an AccountID and rk_test_ ReadKeyFile.
type ReconcileConfig struct {
	payworker.WorkerConfig `yaml:",inline"`
	AccountID              string `yaml:"AccountID"`
	ReadKeyFile            string `yaml:"ReadKeyFile"`
}

// Settlement verifies test-mode paystripe database ownership, Stripe intent
// read privileges, plan access, and optional extra checks, returning a
// configured jobs.Registry (with 6s/8s stop budgets and periodic
// reconciliation) and SettlementRecorder.
func Settlement(ctx context.Context, pool *pgxpool.Pool, accountID string, plan payworker.SettlementPlan, check func(context.Context, *pgxpool.Pool) error) (*jobs.Registry, *payworker.SettlementRecorder, error) {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	access := func(ctx context.Context) error {
		if err := paymentstate.CheckStripe(ctx, pool, accountID); err != nil {
			return err
		}
		if err := jobs.CheckAccessFor(ctx, pool, "stripe_settlement_read", `SELECT has_table_privilege('app.payments','SELECT')
        AND has_table_privilege('app.payment_facts','SELECT')
        AND has_table_privilege('app.stripe_intents','SELECT')
        AND NOT has_any_column_privilege('app.stripe_intents','UPDATE')
        AND NOT has_table_privilege('app.stripe_intents','DELETE,TRUNCATE')`); err != nil {
			return err
		}
		if err := plan.CheckAccess(ctx, pool); err != nil {
			return err
		}
		if check != nil {
			return check(ctx, pool)
		}
		return nil
	}
	if err := access(ctx); err != nil {
		return nil, nil, jobs.RequiredAccessError(err)
	}
	r.Require(access)
	settle, err := plan.Recorder()
	if err != nil {
		return nil, nil, err
	}
	plan.DeclareJobs(r)
	return maintenance.DeclareJobsAndScheduleReconciliation(r), settle, nil
}

func checkExecution(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "stripe_execution", `SELECT has_table_privilege('app.stripe_intents','INSERT')
        AND has_table_privilege('app.stripe_dispatch','SELECT')
        AND has_column_privilege('app.stripe_dispatch','payment_id','INSERT')
        AND has_column_privilege('app.stripe_dispatch','confirm_authorized_at','UPDATE')
        AND has_column_privilege('app.stripe_dispatch','stop_reason','UPDATE')`)
}
