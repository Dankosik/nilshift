package svc

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/payments/internal/api"
)

const (
	defaultPayBySeconds = int64(900)
	maxPayBySeconds     = int64(86400)
	readTimeout         = 450 * time.Millisecond
	writeTimeout        = 2 * time.Second

	StartPaymentStatus = payenqueue.AcceptedStatus
)

var (
	ErrForbidden             = payenqueue.ErrForbidden
	ErrInvalid               = payenqueue.ErrInvalid
	ErrNotFound              = errors.New("payment_not_found")
	ErrConflict              = payenqueue.ErrReservationPaymentExists
	ErrDependencyTimeout     = errors.New("payment_dependency_timeout")
	ErrDependencyUnavailable = errors.New("payment_dependency_unavailable")
	errQuery                 = errors.New("payment query failed")
)

type Actor struct {
	TenantID    string
	PrincipalID string
}

func (a Actor) valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.PrincipalID)
}

func (a Actor) StartPaymentScope(key string) idempotency.Scope {
	return idempotency.Scope{
		TenantID:    a.TenantID,
		PrincipalID: a.PrincipalID,
		Operation:   "payment.start",
		Key:         key,
	}
}

type StartRequest struct {
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
	PayBySeconds  int64
}

func (StartRequest) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type PaymentView struct {
	PaymentID     string            `json:"payment_id"`
	ReservationID string            `json:"reservation_id"`
	OrderID       string            `json:"order_id,omitzero"`
	AmountMinor   int64             `json:"amount_minor"`
	Currency      string            `json:"currency"`
	Status        api.PaymentStatus `json:"status"`
	CreatedAt     time.Time         `json:"created_at"`
	FinalizedAt   *time.Time        `json:"finalized_at,omitzero"`
}

type Service struct {
	Pool     *pgxpool.Pool
	Payments *payenqueue.Producer
}

func NewStripe(pool *pgxpool.Pool, accountID string) (*Service, error) {
	if pool == nil || accountID == "" {
		return nil, ErrInvalid
	}
	p, err := payenqueue.NewStripeProducer(accountID)
	if err != nil {
		return nil, err
	}
	return &Service{Pool: pool, Payments: p}, nil
}

func New(pool *pgxpool.Pool) (*Service, error) {
	if pool == nil {
		return nil, ErrInvalid
	}
	p, err := payenqueue.NewProducer()
	if err != nil {
		return nil, err
	}
	return &Service{Pool: pool, Payments: p}, nil
}

func Writes() postgres.WriteBudget {
	b := postgres.DefaultWriteBudget()
	b.Timeout = writeTimeout
	return b
}

func (s *Service) db() postgres.Operation {
	return Writes().Operation(postgres.Observer{Pool: s.Pool, Message: "payments postgres", MapError: mapPaymentError})
}

func (s *Service) CheckSchema(ctx context.Context) error {
	if s == nil || s.Pool == nil || !s.Payments.Valid() {
		return ErrDependencyUnavailable
	}
	return s.Payments.CheckSchema(ctx, s.db())
}

func (s *Service) CheckAccess(ctx context.Context) error {
	if s == nil || s.Pool == nil || !s.Payments.Valid() {
		return ErrDependencyUnavailable
	}
	return s.Payments.CheckCommandAccess(ctx, s.db())
}

func (s *Service) Ready(ctx context.Context) bool {
	return s.CheckAccess(ctx) == nil
}

func (s *Service) StartPayment(ctx context.Context, actor Actor, key string, req StartRequest) (payenqueue.Accepted, idempotency.Outcome, error) {
	if s == nil {
		return payenqueue.Accepted{}, "", ErrDependencyUnavailable
	}
	return s.Payments.Accept(ctx, s.db(), payenqueue.Start{
		Scope:       actor.StartPaymentScope(key),
		Observation: command.Observation{LogMessage: "payment start", TimedOut: ErrDependencyTimeout, Unavailable: ErrDependencyUnavailable},
		Intent: payenqueue.Intent{
			ReservationID: req.ReservationID, OrderID: req.OrderID,
			AmountMinor: req.AmountMinor, Currency: req.Currency,
		},
		CheckInput: func() error {
			if req.PayBySeconds < 0 || req.PayBySeconds > maxPayBySeconds {
				return ErrInvalid
			}
			return nil
		},
		AuthorizeTx: func(ctx context.Context, tx pgx.Tx) (time.Time, error) {
			seconds := cmp.Or(req.PayBySeconds, defaultPayBySeconds)
			var deadline time.Time
			err := tx.QueryRow(ctx, "SELECT clock_timestamp() + $1::bigint * interval '1 second'", seconds).Scan(&deadline)
			return deadline, err
		},
		AuthorizeReplay: func(context.Context, idempotency.RowQuerier, payenqueue.Intent) error {
			return nil
		},
	}, req.PaymentToken)
}

func (s *Service) GetPayment(parent context.Context, actor Actor, paymentID string) (PaymentView, error) {
	if !actor.valid() {
		return PaymentView{}, ErrForbidden
	}
	if !strict.ValidUUID(paymentID) {
		return PaymentView{}, ErrInvalid
	}
	if s == nil || s.Pool == nil {
		return PaymentView{}, ErrDependencyUnavailable
	}
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	ref := paymentstate.Reference{PaymentID: paymentID, TenantID: actor.TenantID, PrincipalID: actor.PrincipalID}
	return s.db().Read(ctx, "read", func(conn *pgx.Conn) (PaymentView, error) {
		p, err := paymentstate.Current(ctx, conn, ref)
		if err != nil {
			return PaymentView{}, err
		}
		return PaymentView{
			PaymentID: ref.PaymentID, ReservationID: p.ReservationID, OrderID: p.OrderID, AmountMinor: p.AmountMinor, Currency: p.Currency,
			Status: api.PaymentStatus(p.OwnerStatus()), CreatedAt: p.CreatedAt, FinalizedAt: p.FinalizedAt,
		}, nil
	})
}

func mapPaymentError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, ErrConflict):
		return postgres.Result{Outcome: "conflict", Cause: "conflict", Err: ErrConflict}
	case errors.Is(err, ErrInvalid):
		return postgres.Result{Outcome: "failed", Cause: "invalid", Err: ErrInvalid}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: idempotency.ErrUnresolved}
	case errors.Is(err, ErrDependencyTimeout):
		return postgres.Result{Outcome: "timeout", Cause: "deadline", Err: ErrDependencyTimeout}
	case errors.Is(err, ErrDependencyUnavailable):
		return postgres.Result{Outcome: "unavailable", Cause: "failed", Err: ErrDependencyUnavailable}
	}
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	switch kind {
	case postgres.Canceled:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.Canceled}
	case postgres.Timeout:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: ErrDependencyTimeout}
	case postgres.Unavailable:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: ErrDependencyUnavailable}
	case postgres.Target:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: postgres.ErrTarget}
	default:
		return postgres.Result{Outcome: "failed", Cause: cause, Err: errQuery}
	}
}
