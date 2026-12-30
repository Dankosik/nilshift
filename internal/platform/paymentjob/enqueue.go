package payenqueue

import (
	"context"
	"errors"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

const (
	Kind  = "payment_settle_v1"
	Queue = "payments"

	InsertAccessSQL = enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.payments', col, 'INSERT'))
		FROM unnest(ARRAY[` + paymentstate.PaymentInsertColumns + `]) AS col)`
)

var (
	ErrInvalid                  = errors.New("payment_spec_invalid")
	ErrReservationPaymentExists = errors.New("payment_exists_for_reservation")
)

type Args struct {
	PaymentID string `json:"payment_id"`
}

func (Args) Kind() string { return Kind }

func (Args) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

type ReconcileArgs struct {
	PaymentID   string `json:"payment_id,omitempty"`
	OverdueOnly bool   `json:"overdue_only,omitempty"`
}

const UnfinishedJobSQL = `j.state NOT IN (` + enqueue.TerminalStatesSQL + `)`

const OverdueWithoutActiveJobSQL = `COALESCE(p.poll_until,p.pay_by) <= now()
	AND NOT EXISTS (SELECT FROM app.river_job j WHERE j.id=p.river_job_id AND ` + UnfinishedJobSQL + `)`

func (ReconcileArgs) Kind() string { return "payment_reconcile_v1" }

func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

func RequestReconciliationTx(ctx context.Context, tx pgx.Tx, paymentID string) (int64, error) {
	return reconcileTx(ctx, tx, ReconcileArgs{PaymentID: paymentID})
}

func ReconcileOverdueTx(ctx context.Context, tx pgx.Tx, paymentID string) (int64, error) {
	return reconcileTx(ctx, tx, ReconcileArgs{PaymentID: paymentID, OverdueOnly: true})
}

func reconcileTx(ctx context.Context, tx pgx.Tx, args ReconcileArgs) (int64, error) {
	if !strict.ValidUUID(args.PaymentID) || tx == nil {
		return 0, ErrInvalid
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return 0, err
	}
	inserted, err := client.InsertTx(ctx, tx, args, nil)
	if err != nil {
		return 0, err
	}
	return inserted.Job.ID, nil
}

type Spec struct {
	PaymentID     string
	TenantID      string
	PrincipalID   string
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
	PayBy         time.Time
}

func (Spec) String() string       { return "[redacted]" }
func (Spec) GoString() string     { return "payenqueue.Spec{[redacted]}" }
func (Spec) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (s Spec) Validate() error {
	if s.PaymentID != "" && !strict.ValidUUID(s.PaymentID) {
		return ErrInvalid
	}
	if !strict.ValidUUID(s.TenantID) || !strict.ValidUUID(s.PrincipalID) {
		return ErrInvalid
	}
	if !strict.ValidUUID(s.ReservationID) || !strict.ValidUUID(s.OrderID) {
		return ErrInvalid
	}
	if !validAmount(s.AmountMinor, s.Currency) || !validPaymentToken(s.PaymentToken) || s.PayBy.IsZero() {
		return ErrInvalid
	}
	return nil
}

func StartTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) (string, error) {
	return startTx(ctx, tx, client, spec, "")
}

const (
	StripeQueue              = "stripe_payments"
	StripeTestToken          = "tok_stripe_visa"
	maxStripeCardAmountMinor = 999_999_999_999
)

type StripeArgs Args

func (StripeArgs) Kind() string                 { return "stripe_settle_v1" }
func (StripeArgs) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: StripeQueue} }

func StartStripeTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec, accountID string) (string, error) {
	if accountID == "" || spec.PaymentToken != StripeTestToken || spec.AmountMinor > maxStripeCardAmountMinor {
		return "", ErrInvalid
	}
	return startTx(ctx, tx, client, spec, accountID)
}

func startTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec, accountID string) (string, error) {
	if tx == nil || client == nil {
		return "", ErrInvalid
	}
	if err := spec.Validate(); err != nil {
		return "", err
	}
	paymentID := spec.PaymentID
	if paymentID == "" {
		paymentID = uuid.NewV7().String()
	}
	const insert = `INSERT INTO app.payments
		(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, payment_token, pay_by`
	args := []any{paymentID, spec.TenantID, spec.PrincipalID, spec.ReservationID, spec.OrderID, spec.AmountMinor, spec.Currency, spec.PaymentToken, spec.PayBy.UTC()}
	var job river.JobArgs = Args{PaymentID: paymentID}
	query := insert + `) SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9 WHERE current_database()='` + paymentstate.Owner + `'`
	if accountID != "" {
		query = insert + `,stripe_account) SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,account_id
            FROM app.stripe_profile WHERE current_database()='` + paymentstate.StripeOwner + `' AND account_id=$10 AND NOT live_mode`
		args = append(args, accountID)
		job = StripeArgs{PaymentID: paymentID}
	}
	tag, err := tx.Exec(ctx, query, args...)
	if err != nil {
		if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.UniqueViolation &&
			pg.ConstraintName == paymentstate.ReservationUniqueIndex {
			return "", ErrReservationPaymentExists
		}
		return "", err
	}
	if tag.RowsAffected() != 1 {
		return "", ErrInvalid
	}
	if _, err := client.InsertTx(ctx, tx, job, nil); err != nil {
		return "", err
	}
	return paymentID, nil
}

func validAmount(minor int64, currency string) bool {
	return minor > 0 && ValidCurrency(currency)
}

func ValidCurrency(s string) bool {
	if len(s) != 3 {
		return false
	}
	for i := range 3 {
		if s[i] < 'A' || s[i] > 'Z' {
			return false
		}
	}
	return true
}

func validPaymentToken(s string) bool {
	return strict.CleanBounded(s, 256)
}
