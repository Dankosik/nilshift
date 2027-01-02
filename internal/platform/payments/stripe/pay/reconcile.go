package stripepay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/internal/platform/payments/job"
	payworker "example.com/backend/internal/platform/payments/worker"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type reconciler struct {
	pool   *pgxpool.Pool
	reader *Reader
	settle *payworker.SettlementRecorder
}

func (w reconciler) work(ctx context.Context, job *river.Job[payenqueue.ReconcileArgs]) error {
	return payworker.Reconcile(ctx, w.pool, job, w.settle, w.observe, checkBindingTx)
}

func (w reconciler) observe(ctx context.Context, expected payworker.Inquiry) (payworker.Observation[Binding], bool, error) {
	source := stripehook.Source{AccountID: w.reader.AccountID()}
	binding, err := ByPayment(ctx, w.pool, source, expected.PaymentID)
	if err != nil {
		return payworker.Observation[Binding]{}, false, err
	}
	result, err := w.reader.Retrieve(ctx, binding)
	return payworker.Observation[Binding]{Result: result, Proof: binding}, err == nil, err
}

func checkBindingTx(ctx context.Context, tx pgx.Tx, binding Binding) error {
	err := binding.LockAndCheckTx(ctx, tx)
	if errors.Is(err, ErrBindingConflict) {
		return river.JobCancel(err)
	}
	return err
}
