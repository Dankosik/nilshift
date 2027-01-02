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
	return strict.ValidUUID(i.ReservationID) &&
		(i.OrderID == "" || strict.ValidUUID(i.OrderID)) &&
		validAmount(i.AmountMinor, i.Currency)
}

func (i Intent) matchesPayment(payment Intent) bool {
	return i.ReservationID == payment.ReservationID &&
		(i.OrderID == "" || i.OrderID == payment.OrderID) &&
		i.AmountMinor == payment.AmountMinor &&
		i.Currency == payment.Currency
}

func (i Intent) consistentWith(accepted Accepted, persisted Intent) bool {
	return i.ReservationID == accepted.ReservationID &&
		i.OrderID == accepted.OrderID &&
		validAmount(i.AmountMinor, i.Currency) &&
		i.matchesPayment(persisted)
}

// Accepted is the receipt-stored response returned when a payment is accepted
// or replayed.
type Accepted struct {
	PaymentID     string              `json:"payment_id"`
	ReservationID string              `json:"reservation_id"`
	OrderID       string              `json:"order_id,omitzero"`
	Status        paymentstate.Status `json:"status"`
}

func (a Accepted) valid() bool {
	return strict.ValidUUID(a.PaymentID) &&
		strict.ValidUUID(a.ReservationID) &&
		a.Status == paymentstate.StatusPending &&
		(a.OrderID == "" || strict.ValidUUID(a.OrderID))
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

var receipt = idempotency.JSON[Intent, Accepted]{
	ComparisonVersion: 1,
	ResponseVersion:   1,
	HTTPStatus:        AcceptedStatus,
}

// Accept runs an idempotent receipt command that validates start and token,
// persists the payment and River settlement job inside the winning transaction,
// or replays the saved Accepted response after rechecking ownership and intent.
func (p *Producer) Accept(ctx context.Context, db postgres.Operation, start Start, token string) (Accepted, idempotency.Outcome, error) {
	obs := start.Observation
	obs.Denied = append(slices.Clone(obs.Denied), ErrForbidden)
	obs.Unavailable = cmp.Or(obs.Unavailable, postgres.ErrTarget)
	return command.Run(ctx, db, command.Op[Accepted]{
		Scope:       start.Scope,
		Observation: obs,
		CheckBeforeLookup: func() error {
			return p.checkAccept(db, start, token, obs.Unavailable)
		},
		PrepareCandidateTx: start.Intent.prepare,
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, accepted Accepted, _ time.Time) error {
			return p.applyWinnerTx(ctx, tx, start, token, accepted)
		},
		Replay: start.replay,
	})
}

func (p *Producer) checkAccept(db postgres.Operation, start Start, token string, unavailable error) error {
	if err := p.validateStart(start, token); err != nil {
		return err
	}
	if !p.Valid() || db.Pool == nil {
		return unavailable
	}
	if start.AuthorizeTx == nil || start.AuthorizeReplay == nil {
		return command.ErrInvalid
	}
	return nil
}

func (p *Producer) applyWinnerTx(ctx context.Context, tx pgx.Tx, start Start, token string, accepted Accepted) error {
	deadline, err := start.AuthorizeTx(ctx, tx)
	if err != nil {
		return err
	}
	_, err = p.StartTx(ctx, tx, Spec{
		PaymentID:     accepted.PaymentID,
		TenantID:      start.Scope.TenantID,
		PrincipalID:   start.Scope.PrincipalID,
		ReservationID: accepted.ReservationID,
		OrderID:       accepted.OrderID,
		AmountMinor:   start.Intent.AmountMinor,
		Currency:      start.Intent.Currency,
		PaymentToken:  token,
		PayBy:         deadline,
	})
	return err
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
	accepted := Accepted{
		PaymentID:     uuid.NewV7().String(),
		ReservationID: i.ReservationID,
		OrderID:       i.OrderID,
		Status:        paymentstate.StatusPending,
	}
	saved, err := receipt.Encode(i, accepted)
	return accepted, saved, err
}

func (s Start) replay(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (Accepted, error) {
	return receipt.Replay(saved,
		func(accepted Accepted) (func(Intent) bool, error) {
			return s.verifySavedReceipt(ctx, db, accepted)
		},
		func(original Intent) bool { return original == s.Intent },
	)
}

func (s Start) verifySavedReceipt(ctx context.Context, db idempotency.RowQuerier, accepted Accepted) (func(Intent) bool, error) {
	if !accepted.valid() {
		return nil, idempotency.ErrUnresolved
	}
	payment, err := s.loadOwnedPayment(ctx, db, accepted.PaymentID)
	if err != nil {
		return nil, err
	}
	if err := s.AuthorizeReplay(ctx, db, payment); err != nil {
		return nil, err
	}
	return func(original Intent) bool {
		return original.consistentWith(accepted, payment)
	}, nil
}

func (s Start) loadOwnedPayment(ctx context.Context, db idempotency.RowQuerier, paymentID string) (Intent, error) {
	var payment Intent
	err := db.QueryRow(ctx, paymentstate.OwnedTermsSQL,
		paymentID, s.Scope.TenantID, s.Scope.PrincipalID,
	).Scan(
		&payment.ReservationID,
		&payment.OrderID,
		&payment.AmountMinor,
		&payment.Currency,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Intent{}, ErrForbidden
	}
	if err != nil {
		return Intent{}, err
	}
	return payment, nil
}
