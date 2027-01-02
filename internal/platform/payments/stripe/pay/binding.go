package stripepay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

// ErrBindingConflict indicates a missing, mismatched, or invalid Stripe
// account, mode, amount, currency, or PaymentIntent binding.
var ErrBindingConflict = errors.New("conflicting Stripe payment binding")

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

// BindTx idempotently inserts a row in app.stripe_intents binding paymentID to
// intentID under source inside tx, returning ErrBindingConflict if paymentID
// is already bound to a different intent.
func BindTx(ctx context.Context, tx pgx.Tx, source stripehook.Source, paymentID, intentID string) error {
	if !stripehook.ValidAccountID(source.AccountID) || !stripehook.ValidPaymentIntentID(intentID) {
		return ErrBindingConflict
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.stripe_intents (payment_id, account_id, live_mode, intent_id)
		VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, paymentID, source.AccountID, source.LiveMode, intentID)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	existing, err := ByPayment(ctx, tx, source, paymentID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && existing.IntentID != intentID) {
		return ErrBindingConflict
	}
	return err
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const bindingSQL = `SELECT payment_id::text, account_id, live_mode, intent_id, amount_minor, currency
	FROM app.stripe_intents JOIN app.payments USING (payment_id) WHERE `

// Lookup loads the Binding for (source, intentID) from app.stripe_intents
// joined with app.payments, returning pgx.ErrNoRows if absent or
// ErrBindingConflict on invalid binding metadata.
func Lookup(ctx context.Context, db queryer, source stripehook.Source, intentID string) (Binding, error) {
	return readBinding(db.QueryRow(ctx, bindingSQL+`account_id=$1 AND live_mode=$2 AND intent_id=$3`,
		source.AccountID, source.LiveMode, intentID), source)
}

// ByPayment loads the Binding for paymentID and checks that it matches source.
func ByPayment(ctx context.Context, db queryer, source stripehook.Source, paymentID string) (Binding, error) {
	return readBinding(db.QueryRow(ctx, bindingSQL+`payment_id=$1`, paymentID), source)
}

// LockAndCheckTx locks app.payments FOR UPDATE inside tx and verifies that the
// current test-mode Stripe binding and payment terms still equal b, returning
// ErrBindingConflict on any drift.
func (b Binding) LockAndCheckTx(ctx context.Context, tx pgx.Tx) error {
	row := tx.QueryRow(ctx, bindingSQL+`payment_id=$1 FOR UPDATE OF payments`, b.PaymentID)
	current, err := readBinding(row, stripehook.Source{AccountID: b.AccountID})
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
