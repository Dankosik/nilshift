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
	check := func() error {
		if !strict.ValidUUID(scope.TenantID) || !strict.ValidUUID(scope.PrincipalID) {
			return ErrForbidden
		}
		if !strict.ValidUUID(scope.Key) || !strict.ValidUUID(intent.ReservationID) ||
			intent.OrderID != "" && !strict.ValidUUID(intent.OrderID) ||
			intent.AmountMinor <= 0 || !ValidCurrency(intent.Currency) || !ValidPaymentToken(token) ||
			p != nil && p.stripeAccount != "" && token != StripeTestToken {
			return ErrInvalid
		}
		if start.CheckInput != nil {
			if err := start.CheckInput(); err != nil {
				return err
			}
		}
		if !p.Valid() || db.Pool == nil {
			return obs.Unavailable
		}
		if start.AuthorizeTx == nil || start.AuthorizeReplay == nil {
			return command.ErrInvalid
		}
		return nil
	}
	if !p.Valid() || db.Pool == nil {
		return command.Observe(ctx, scope, obs, func(context.Context) (Accepted, idempotency.Outcome, error) {
			return Accepted{}, "", check()
		})
	}
	return command.Run(ctx, db, command.Op[Accepted]{
		Scope:             scope,
		Observation:       obs,
		CheckBeforeLookup: check,
		PrepareCandidateTx: func(context.Context, pgx.Tx) (Accepted, idempotency.Receipt, error) {
			if intent.OrderID == "" {
				return Accepted{}, idempotency.Receipt{}, ErrInvalid
			}
			a := Accepted{PaymentID: uuid.NewV7().String(), ReservationID: intent.ReservationID, OrderID: intent.OrderID, Status: paymentstate.StatusPending}
			saved, err := receipt.Encode(intent, a)
			return a, saved, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, a Accepted) error {
			deadline, err := start.AuthorizeTx(ctx, tx)
			if err != nil {
				return err
			}
			_, err = p.StartTx(ctx, tx, Spec{
				PaymentID: a.PaymentID, TenantID: scope.TenantID, PrincipalID: scope.PrincipalID,
				ReservationID: a.ReservationID, OrderID: a.OrderID, AmountMinor: intent.AmountMinor,
				Currency: intent.Currency, PaymentToken: token, PayBy: deadline,
			})
			return err
		},
		Replay: start.replay,
	})
}

func (s Start) replay(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (Accepted, error) {
	a, err := receipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(a.PaymentID) || !strict.ValidUUID(a.ReservationID) ||
		a.Status != paymentstate.StatusPending || a.OrderID != "" && !strict.ValidUUID(a.OrderID) {
		return Accepted{}, idempotency.ErrUnresolved
	}
	var p Intent
	err = db.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text,''), amount_minor, currency
		FROM app.payments WHERE payment_id=$1 AND tenant_id=$2 AND principal_id=$3`,
		a.PaymentID, s.Scope.TenantID, s.Scope.PrincipalID).Scan(&p.ReservationID, &p.OrderID, &p.AmountMinor, &p.Currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return Accepted{}, ErrForbidden
	}
	if err != nil {
		return Accepted{}, err
	}
	if err := s.AuthorizeReplay(ctx, db, p); err != nil {
		return Accepted{}, err
	}
	orig, err := receipt.DecodeIntent(saved)
	if err != nil || orig.ReservationID != a.ReservationID || orig.OrderID != a.OrderID ||
		orig.ReservationID != p.ReservationID || orig.OrderID != "" && orig.OrderID != p.OrderID ||
		orig.AmountMinor <= 0 || !ValidCurrency(orig.Currency) || orig.AmountMinor != p.AmountMinor || orig.Currency != p.Currency {
		return Accepted{}, idempotency.ErrUnresolved
	}
	if orig != s.Intent {
		return Accepted{}, idempotency.ErrMismatch
	}
	return a, nil
}
