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
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const AcceptedStatus = http.StatusAccepted

var ErrForbidden = errors.New("payment_forbidden")

type Intent struct {
	ReservationID string `json:"reservation_id"`
	OrderID       string `json:"order_id,omitzero"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
}

func (i Intent) matchesPayment(payment Intent) bool {
	return i.ReservationID == payment.ReservationID &&
		(i.OrderID == "" || i.OrderID == payment.OrderID) &&
		i.AmountMinor == payment.AmountMinor && i.Currency == payment.Currency
}

type Accepted struct {
	PaymentID     string              `json:"payment_id"`
	ReservationID string              `json:"reservation_id"`
	OrderID       string              `json:"order_id,omitzero"`
	Status        paymentstate.Status `json:"status"`
}

type Start struct {
	Scope           idempotency.Scope
	Intent          Intent
	Observation     command.Observation
	CheckInput      func() error
	AuthorizeTx     func(context.Context, pgx.Tx) (time.Time, error)
	AuthorizeReplay func(context.Context, idempotency.RowQuerier, Intent) error
}

var receipt = idempotency.JSON[Intent, Accepted]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: AcceptedStatus}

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
		PrepareCandidateTx: func(context.Context, pgx.Tx) (Accepted, idempotency.Receipt, error) {
			if intent.OrderID == "" {
				return Accepted{}, idempotency.Receipt{}, ErrInvalid
			}
			a := Accepted{
				PaymentID:     uuid.NewV7().String(),
				ReservationID: intent.ReservationID,
				OrderID:       intent.OrderID,
				Status:        paymentstate.StatusPending,
			}
			saved, err := receipt.Encode(intent, a)
			return a, saved, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, a Accepted) error {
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
	if !strict.ValidUUID(scope.Key) || !strict.ValidUUID(intent.ReservationID) ||
		intent.OrderID != "" && !strict.ValidUUID(intent.OrderID) ||
		intent.AmountMinor <= 0 || !ValidCurrency(intent.Currency) {
		return ErrInvalid
	}
	if !ValidPaymentToken(token) || p != nil && p.stripeAccount != "" && token != StripeTestToken {
		return ErrInvalid
	}
	if start.CheckInput != nil {
		return start.CheckInput()
	}
	return nil
}

func (s Start) replay(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (Accepted, error) {
	accepted, err := receipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(accepted.PaymentID) || !strict.ValidUUID(accepted.ReservationID) ||
		accepted.Status != paymentstate.StatusPending || accepted.OrderID != "" && !strict.ValidUUID(accepted.OrderID) {
		return Accepted{}, idempotency.ErrUnresolved
	}
	var payment Intent
	err = db.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text,''), amount_minor, currency
		FROM app.payments WHERE payment_id=$1 AND tenant_id=$2 AND principal_id=$3`,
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
		original.AmountMinor <= 0 || !ValidCurrency(original.Currency) || !original.matchesPayment(payment) {
		return Accepted{}, idempotency.ErrUnresolved
	}
	if original != s.Intent {
		return Accepted{}, idempotency.ErrMismatch
	}
	return accepted, nil
}
