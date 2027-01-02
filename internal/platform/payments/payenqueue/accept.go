package payenqueue

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

// AcceptedStatus is the HTTP status recorded in idempotency receipts for
// accepted asynchronous payment submissions.
const AcceptedStatus = http.StatusAccepted

// ErrForbidden indicates missing/invalid actor identity or denied ownership on replay.
var ErrForbidden = errors.New("payment_forbidden")

// Intent holds the domain terms compared during idempotent payment replay.
type Intent struct {
	ReservationID string `json:"reservation_id"`
	OrderID       string `json:"order_id,omitzero"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
}

func (i Intent) valid() bool {
	return strict.ValidUUID(i.ReservationID) && (i.OrderID == "" || strict.ValidUUID(i.OrderID)) &&
		validAmount(i.AmountMinor, i.Currency)
}

func (i Intent) matchesPayment(payment Intent) bool {
	return i.ReservationID == payment.ReservationID &&
		(i.OrderID == "" || i.OrderID == payment.OrderID) &&
		i.AmountMinor == payment.AmountMinor && i.Currency == payment.Currency
}

// Accepted is the receipt-stored response returned when a payment is accepted
// or replayed.
type Accepted struct {
	PaymentID     string              `json:"payment_id"`
	ReservationID string              `json:"reservation_id"`
	OrderID       string              `json:"order_id,omitzero"`
	Status        paymentstate.Status `json:"status"`
}

// Start configures one idempotent Producer.Accept invocation.
type Start struct {
	Scope       idempotency.Scope
	Intent      Intent
	Observation command.Observation
	// CheckInput optionally runs additional input checks before receipt lookup.
	CheckInput func() error
	// AuthorizeTx authorizes the winning payment inside tx and returns its pay_by deadline.
	AuthorizeTx func(context.Context, pgx.Tx) (time.Time, error)
	// AuthorizeReplay rechecks caller rights against the persisted payment terms during replay.
	AuthorizeReplay func(context.Context, idempotency.RowQuerier, Intent) error
}

var receipt = idempotency.JSON[Intent, Accepted]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: AcceptedStatus}

// Accept runs an idempotent receipt command that validates start and token,
// persists the payment and River settlement job inside the winning transaction,
// or replays the saved Accepted response after rechecking ownership and intent.
func (p *Producer) Accept(ctx context.Context, db postgres.Operation, start Start, token string) (Accepted, idempotency.Outcome, error) {
	scope, intent := start.Scope, start.Intent
	obs := start.Observation
	obs.Denied = append(slices.Clone(obs.Denied), ErrForbidden)
	obs.Unavailable = cmp.Or(obs.Unavailable, postgres.ErrTarget)
	return command.Run(ctx, db, command.Op[Accepted]{
		Scope:       scope,
		Observation: obs,
		CheckBeforeLookup: func() error {
			if err := p.validateStart(start, token); err != nil {
				return err
			}
			if !p.Valid() || db.Pool == nil {
				return obs.Unavailable
			}
			if start.AuthorizeTx == nil || start.AuthorizeReplay == nil {
				return command.ErrInvalid
			}
			return nil
		},
		PrepareCandidateTx: intent.prepare,
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, a Accepted, _ time.Time) error {
			deadline, err := start.AuthorizeTx(ctx, tx)
			if err != nil {
				return err
			}
			_, err = p.StartTx(ctx, tx, Spec{
				PaymentID:     a.PaymentID,
				TenantID:      scope.TenantID,
				PrincipalID:   scope.PrincipalID,
				ReservationID: a.ReservationID,
				OrderID:       a.OrderID,
				AmountMinor:   intent.AmountMinor,
				Currency:      intent.Currency,
				PaymentToken:  token,
				PayBy:         deadline,
			})
			return err
		},
		Replay: start.replay,
	})
}

func (p *Producer) validateStart(start Start, token string) error {
	scope, intent := start.Scope, start.Intent
	if !strict.ValidUUID(scope.TenantID) || !strict.ValidUUID(scope.PrincipalID) {
		return ErrForbidden
	}
	if !strict.ValidUUID(scope.Key) || !intent.valid() || !p.validToken(token) {
		return ErrInvalid
	}
	if start.CheckInput != nil {
		return start.CheckInput()
	}
	return nil
}

func (i Intent) prepare(context.Context, pgx.Tx) (Accepted, idempotency.Receipt, error) {
	if i.OrderID == "" {
		return Accepted{}, idempotency.Receipt{}, ErrInvalid
	}
	a := Accepted{
		PaymentID:     uuid.NewV7().String(),
		ReservationID: i.ReservationID,
		OrderID:       i.OrderID,
		Status:        paymentstate.StatusPending,
	}
	saved, err := receipt.Encode(i, a)
	return a, saved, err
}

func (s Start) replay(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (Accepted, error) {
	accepted, err := receipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(accepted.PaymentID) || !strict.ValidUUID(accepted.ReservationID) ||
		accepted.Status != paymentstate.StatusPending || accepted.OrderID != "" && !strict.ValidUUID(accepted.OrderID) {
		return Accepted{}, idempotency.ErrUnresolved
	}
	var payment Intent
	err = db.QueryRow(ctx, paymentstate.OwnedTermsSQL,
		accepted.PaymentID, s.Scope.TenantID, s.Scope.PrincipalID).Scan(
		&payment.ReservationID, &payment.OrderID, &payment.AmountMinor, &payment.Currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return Accepted{}, ErrForbidden
	}
	if err != nil {
		return Accepted{}, err
	}
	if err := s.AuthorizeReplay(ctx, db, payment); err != nil {
		return Accepted{}, err
	}
	original, err := receipt.DecodeIntent(saved)
	if err != nil || original.ReservationID != accepted.ReservationID || original.OrderID != accepted.OrderID ||
		!validAmount(original.AmountMinor, original.Currency) || !original.matchesPayment(payment) {
		return Accepted{}, idempotency.ErrUnresolved
	}
	if original != s.Intent {
		return Accepted{}, idempotency.ErrMismatch
	}
	return accepted, nil
}
