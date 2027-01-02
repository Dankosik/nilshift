package stripepay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/service/strict"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

// ErrBindingConflict indicates a missing, mismatched, or invalid Stripe
// account, mode, amount, currency, or PaymentIntent binding.
var ErrBindingConflict = errors.New("conflicting Stripe payment binding")

// RowQuerier abstracts single-row PostgreSQL queries over *pgxpool.Pool,
// *pgx.Conn, or pgx.Tx.
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Binding links a local payment UUID and its terms to a Stripe PaymentIntent ID
// on one account and mode.
type Binding struct {
	PaymentID   string
	AccountID   string
	LiveMode    bool
	IntentID    string
	AmountMinor int64
	Currency    string
}

func (b Binding) validTestBinding() bool {
	return !b.LiveMode &&
		stripehook.ValidAccountID(b.AccountID) &&
		stripehook.ValidPaymentIntentID(b.IntentID) &&
		strict.ValidUUID(b.PaymentID) &&
		b.AmountMinor > 0 &&
		b.Currency != ""
}

func (b Binding) validForAccount(accountID string) bool {
	return b.AccountID == accountID && b.validTestBinding()
}

func testSource(accountID string) stripehook.Source {
	return stripehook.Source{AccountID: accountID}
}

const (
	insertBindingSQL = `INSERT INTO app.stripe_intents (payment_id, account_id, live_mode, intent_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT DO NOTHING`
	bindingSelectSQL = `SELECT payment_id::text, account_id, live_mode, intent_id, amount_minor, currency
		FROM app.stripe_intents
		JOIN app.payments USING (payment_id)`
	lookupByIntentSQL  = bindingSelectSQL + ` WHERE account_id = $1 AND live_mode = $2 AND intent_id = $3`
	lookupByPaymentSQL = bindingSelectSQL + ` WHERE payment_id = $1`
	lockBindingSQL     = bindingSelectSQL + ` WHERE payment_id = $1 FOR UPDATE OF payments`
)

// BindTx idempotently inserts a row in app.stripe_intents binding paymentID to
// intentID under source inside tx, returning ErrBindingConflict if tx is nil,
// inputs are invalid, or paymentID is already bound to a different intent.
func BindTx(ctx context.Context, tx pgx.Tx, source stripehook.Source, paymentID, intentID string) error {
	if tx == nil || !stripehook.ValidAccountID(source.AccountID) || !strict.ValidUUID(paymentID) || !stripehook.ValidPaymentIntentID(intentID) {
		return ErrBindingConflict
	}
	tag, err := tx.Exec(ctx, insertBindingSQL, paymentID, source.AccountID, source.LiveMode, intentID)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	existing, err := ByPayment(ctx, tx, source, paymentID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && existing.IntentID != intentID) {
		return ErrBindingConflict
	}
	return err
}

// Lookup loads the Binding for (source, intentID) from app.stripe_intents
// joined with app.payments, returning pgx.ErrNoRows if absent or
// ErrBindingConflict when db is nil or binding metadata is invalid.
func Lookup(ctx context.Context, db RowQuerier, source stripehook.Source, intentID string) (Binding, error) {
	if db == nil {
		return Binding{}, ErrBindingConflict
	}
	row := db.QueryRow(ctx, lookupByIntentSQL, source.AccountID, source.LiveMode, intentID)
	return readBinding(row, source)
}

// ByPayment loads the Binding for paymentID and checks that it matches source.
func ByPayment(ctx context.Context, db RowQuerier, source stripehook.Source, paymentID string) (Binding, error) {
	if db == nil {
		return Binding{}, ErrBindingConflict
	}
	row := db.QueryRow(ctx, lookupByPaymentSQL, paymentID)
	return readBinding(row, source)
}

// LockAndCheckTx locks app.payments FOR UPDATE inside tx and verifies that the
// current test-mode Stripe binding and payment terms still equal b, returning
// ErrBindingConflict if tx is nil, b is invalid, or the stored row drifted.
func (b Binding) LockAndCheckTx(ctx context.Context, tx pgx.Tx) error {
	if tx == nil || !b.validTestBinding() {
		return ErrBindingConflict
	}
	row := tx.QueryRow(ctx, lockBindingSQL, b.PaymentID)
	current, err := readBinding(row, testSource(b.AccountID))
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != b) {
		return ErrBindingConflict
	}
	return err
}

func readBinding(row pgx.Row, source stripehook.Source) (Binding, error) {
	var b Binding
	if err := row.Scan(&b.PaymentID, &b.AccountID, &b.LiveMode, &b.IntentID, &b.AmountMinor, &b.Currency); err != nil {
		return Binding{}, err
	}
	if b.AccountID != source.AccountID || b.LiveMode != source.LiveMode || !stripehook.ValidPaymentIntentID(b.IntentID) {
		return Binding{}, ErrBindingConflict
	}
	return b, nil
}
