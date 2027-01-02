//go:build integration

package integration_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/stripe/stripenotice"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/payments/stripe/striperelay"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func testStripeMaintenanceLeaders(t *testing.T, cluster *pgtest.Cluster) {
	ctx := t.Context()
	f := stripeWebhook(t, cluster, true)
	transport := inquiryTransport(t, func(http.ResponseWriter, *http.Request) { t.Error("empty scan contacted a payment") })
	writeKey := filepath.Join(t.TempDir(), "write")
	check(t, os.WriteFile(writeKey, []byte("rk_test_exec"), 0o600))
	reader := stripepay.ReconcileConfig{ReadKeyFile: f.readKey, AccountID: f.source.AccountID}
	exec, err := assembleStripe(t, f.worker, stripepay.WorkerConfig{WriteKeyFile: writeKey, AccountID: f.source.AccountID}, stripepay.WorkerCommand(outcome.Settlement(), transport))
	check(t, err)
	notices, err := assembleStripe(t, f.worker, reader, stripenotice.Command(outcome.Settlement(), transport))
	check(t, err)
	runner := striperelay.Runner(outcome.Publication())
	relaying := runner.Registry(f.worker, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		t.Error("unexpected publish")
		return nil, js.ErrNoStreamResponse
	})
	direct, _, err := stripepay.Settlement(ctx, f.worker, f.source.AccountID, outcome.Settlement(), nil)
	check(t, err)
	jobs.RegisterWorker(direct, 1, river.WorkFunc(func(context.Context, *river.Job[payenqueue.StripeArgs]) error {
		t.Error("empty scan found a payment to execute")
		return nil
	}))
	for _, leader := range []*jobs.Registry{exec, notices, relaying, direct} {
		done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, leader) })
		awaitSQLOrDone(t, ctx, f.db, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(
			SELECT FROM app.river_job j CROSS JOIN app.river_leader l WHERE j.kind='payment_reconcile_v1'
			AND j.queue='payments' AND j.attempt=0 AND j.created_at>=l.elected_at)`)
		check(t, stop())
		reconcile, err := assembleStripe(t, f.worker, reader, stripepay.ReconcileCommand(outcome.Settlement(), transport))
		check(t, err)
		done, wait, stop = startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, reconcile) })
		awaitSQLOrDone(t, ctx, f.db, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(
			SELECT FROM app.river_job j CROSS JOIN app.river_leader l WHERE j.kind='payment_reconcile_v1'
			AND j.state='completed' AND j.attempted_by[1]=l.leader_id)
			AND NOT EXISTS(SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state<>'completed')`)
		check(t, stop())
	}
}
