package payenqueue

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// Kind is the River job kind for standard payment settlement jobs.
	Kind = "payment_settle_v1"
	// Queue is the River queue for standard payment settlement and reconciliation jobs.
	Queue = "payments"

	// InsertAccessSQL verifies River insert grants and app.payments producer column INSERT grants.
	InsertAccessSQL = enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.payments', col, 'INSERT'))
		FROM unnest(ARRAY[` + paymentstate.PaymentInsertColumns + `]) AS col)`
)

var (
	// ErrInvalid indicates an invalid payment specification, token, currency, or database profile.
	ErrInvalid = errors.New("payment_spec_invalid")
	// ErrReservationPaymentExists indicates a payment already exists for (tenant_id, reservation_id).
	ErrReservationPaymentExists = errors.New("payment_exists_for_reservation")
)

// Args is the River job payload for standard payment settlement.
type Args struct {
	PaymentID string `json:"payment_id"`
}

// Kind returns Kind.
func (Args) Kind() string { return Kind }

// InsertOpts routes Args jobs to Queue.
func (Args) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

// ReconcileArgs is the River job payload for targeted or periodic overdue
// payment status reconciliation.
type ReconcileArgs struct {
	PaymentID   string `json:"payment_id,omitempty"`
	OverdueOnly bool   `json:"overdue_only,omitempty"`
}

// UnfinishedJobSQL matches River jobs (aliased j) that have not reached a terminal state.
const UnfinishedJobSQL = `j.state NOT IN (` + enqueue.TerminalStatesSQL + `)`

// OverdueWithoutActiveJobSQL matches app.payments rows (aliased p) past
// poll_until/pay_by with no unfinished River job.
const OverdueWithoutActiveJobSQL = `COALESCE(p.poll_until,p.pay_by) <= now()
	AND NOT EXISTS (SELECT FROM app.river_job j WHERE j.id=p.river_job_id AND ` + UnfinishedJobSQL + `)`

// Kind identifies payment reconciliation jobs in River.
func (ReconcileArgs) Kind() string { return "payment_reconcile_v1" }

// InsertOpts routes reconciliation jobs to Queue.
func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

// RequestReconciliationTx enqueues an immediate targeted reconciliation job for
// paymentID inside tx and returns its River job ID.
func RequestReconciliationTx(ctx context.Context, tx pgx.Tx, paymentID string) (int64, error) {
	return reconcileTx(ctx, tx, ReconcileArgs{PaymentID: paymentID})
}

// ReconcileOverdueTx enqueues an overdue-only reconciliation job for paymentID
// inside tx and returns its River job ID.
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

// Spec describes a new payment row and settlement job to create atomically.
// Its formatted and logged representations are redacted to protect PaymentToken.
type Spec struct {
	// PaymentID optionally supplies a UUID; empty generates a new UUIDv7.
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

// String redacts Spec when formatted.
func (Spec) String() string { return "[redacted]" }

// GoString redacts Spec in %#v formatting.
func (Spec) GoString() string { return "payenqueue.Spec{[redacted]}" }

// LogValue redacts Spec in structured logs.
func (Spec) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Validate checks UUIDs, positive amount, ISO-4217 uppercase currency, token
// bounds, and non-zero PayBy deadline.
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

// StartTx inserts an app.payments row in the payments database and enqueues an
// Args River job inside tx, returning the payment UUID or
// ErrReservationPaymentExists on duplicate reservation.
func StartTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) (string, error) {
	return startTx(ctx, tx, client, spec, "")
}

const (
	// StripeQueue is the River queue for test-mode Stripe settlement jobs.
	StripeQueue = "stripe_payments"
	// StripeTestToken is the sole payment token accepted by the test-mode Stripe adapter.
	StripeTestToken          = "tok_stripe_visa"
	maxStripeCardAmountMinor = 999_999_999_999
)

// StripeArgs is the River job payload for test-mode Stripe payment settlement.
type StripeArgs Args

// Kind identifies test-mode Stripe settlement jobs in River.
func (StripeArgs) Kind() string { return "stripe_settle_v1" }

// InsertOpts routes test-mode Stripe settlement jobs to StripeQueue.
func (StripeArgs) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: StripeQueue} }

// StartStripeTx inserts an app.payments row bound to test-mode Stripe
// accountID in the paystripe database and enqueues a StripeArgs River job
// inside tx. It enforces test-mode scope: spec.PaymentToken must equal
// StripeTestToken, AmountMinor <= 999,999,999,999, and app.stripe_profile must
// have NOT live_mode.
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

// ValidCurrency reports whether s is a 3-letter uppercase ASCII currency code.
func ValidCurrency(s string) bool {
	return len(s) == 3 && !strings.ContainsFunc(s, func(r rune) bool { return r < 'A' || r > 'Z' })
}

func validPaymentToken(s string) bool {
	return strict.CleanBounded(s, 256)
}
