package svc

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/schema"
	"example.com/backend/internal/platform/jobs/enqueue"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
)

const (
	defaultPayBySeconds = int64(900)
	maxPayBySeconds     = int64(86400)
	readTimeout         = 450 * time.Millisecond
	writeTimeout        = 2 * time.Second

	comparisonV1 = 1
	responseV1   = 1
)

var (
	ErrForbidden             = errors.New("payment_forbidden")
	ErrInvalid               = errors.New("payment_invalid")
	ErrNotFound              = errors.New("payment_not_found")
	ErrConflict              = errors.New("payment_conflict")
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

type AcceptedPayment struct {
	PaymentID     string                    `json:"payment_id"`
	ReservationID string                    `json:"reservation_id"`
	OrderID       string                    `json:"order_id,omitzero"`
	Status        api.AcceptedPaymentStatus `json:"status"`
}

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

type storedIntent struct {
	ReservationID string `json:"reservation_id"`
	OrderID       string `json:"order_id,omitzero"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
}

type Service struct {
	Pool          *pgxpool.Pool
	Inserter      *river.Client[pgx.Tx]
	stripeAccount string
}

func NewStripe(pool *pgxpool.Pool, accountID string) (*Service, error) {
	if accountID == "" {
		return nil, ErrInvalid
	}
	s, err := New(pool)
	if err != nil {
		return nil, err
	}
	s.stripeAccount = accountID
	return s, nil
}

func New(pool *pgxpool.Pool) (*Service, error) {
	if pool == nil {
		return nil, ErrInvalid
	}
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &Service{Pool: pool, Inserter: inserter}, nil
}

func Writes() postgres.WriteBudget {
	b := postgres.DefaultWriteBudget()
	b.Timeout = writeTimeout
	return b
}

func (s *Service) db() postgres.Operation {
	return Writes().Operation(postgres.Observer{Pool: s.Pool, Message: "payments postgres", MapError: mapPaymentError})
}

const paymentSchemaSQL = `WITH required(rel, col, kind) AS (VALUES
		('app.payments'::regclass, 'payment_id', 'uuid'::regtype),
		('app.payments'::regclass, 'tenant_id', 'uuid'::regtype),
		('app.payments'::regclass, 'principal_id', 'uuid'::regtype),
		('app.payments'::regclass, 'reservation_id', 'uuid'::regtype),
		('app.payments'::regclass, 'order_id', 'uuid'::regtype),
		('app.payments'::regclass, 'currency', 'text'::regtype),
		('app.payments'::regclass, 'payment_token', 'text'::regtype),
		('app.payments'::regclass, 'status', 'text'::regtype),
		('app.payments'::regclass, 'last_error_code', 'text'::regtype),
		('app.payments'::regclass, 'amount_minor', 'bigint'::regtype),
		('app.payments'::regclass, 'pay_by', 'timestamptz'::regtype),
		('app.payments'::regclass, 'created_at', 'timestamptz'::regtype),
		('app.payments'::regclass, 'finalized_at', 'timestamptz'::regtype),
		` + schema.SaveRequiredColumnsSQL + `
	)
	SELECT count(*) = (SELECT count(*) FROM required) FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND (
			(attrelid = 'app.payments'::regclass AND attname IN ('payment_token','last_error_code','finalized_at'))
			OR EXISTS (
				SELECT FROM pg_catalog.pg_constraint
				WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
					AND contype = 'n' AND conenforced AND convalidated
			)
		) AND EXISTS (
			SELECT FROM required WHERE rel = attrelid AND col = attname AND kind = atttypid
		)`

func (s *Service) CheckSchema(ctx context.Context) error {
	if s == nil || s.Pool == nil {
		return ErrDependencyUnavailable
	}
	start := time.Now()
	err := postgres.CheckAccess(ctx, s.Pool, paymentSchemaSQL)
	if err == nil {
		err = idempotency.CheckSaveSchema(ctx, s.Pool)
	}
	return s.db().Observe(ctx, "schema", start, err)
}

func (s *Service) CheckAccess(ctx context.Context) error {
	if s == nil || s.Pool == nil || s.Inserter == nil {
		return ErrDependencyUnavailable
	}
	start := time.Now()
	err := s.probeAccess(ctx)
	err = cmp.Or(ctx.Err(), err)
	_ = s.db().Observe(ctx, "ready", start, err)
	if err != nil {
		return cmp.Or(ctx.Err(), postgres.ErrTarget)
	}
	return nil
}

func (s *Service) probeAccess(ctx context.Context) error {
	profile := "current_database()='" + paymentstate.Owner + "'"
	if s.stripeAccount != "" {
		if err := paymentstate.CheckStripe(ctx, s.Pool, s.stripeAccount); err != nil {
			return err
		}
		profile = "has_column_privilege('app.payments','stripe_account','INSERT')"
	}
	if err := postgres.CheckAccess(ctx, s.Pool, `SELECT `+profile+` AND `+postgres.WritableSQL+`
		AND has_table_privilege('app.request_receipt', 'INSERT')
		AND `+payenqueue.InsertAccessSQL); err != nil {
		return err
	}
	if err := paymentstate.CheckCurrentAccess(ctx, s.Pool); err != nil {
		return err
	}
	return idempotency.CheckLookupAccess(ctx, s.Pool)
}

func (s *Service) Ready(ctx context.Context) bool {
	return s.CheckAccess(ctx) == nil
}

func (s *Service) StartPayment(parent context.Context, actor Actor, key string, req StartRequest) (AcceptedPayment, idempotency.Outcome, error) {
	if s == nil {
		return AcceptedPayment{}, "", ErrDependencyUnavailable
	}
	return command.Run(parent, s.db(), command.Op[AcceptedPayment]{
		Scope:       actor.StartPaymentScope(key),
		Observation: command.Observation{LogMessage: "payment start", Denied: []error{ErrForbidden}, TimedOut: ErrDependencyTimeout, Unavailable: ErrDependencyUnavailable},
		CheckBeforeLookup: func() error {
			if !actor.valid() {
				return ErrForbidden
			}
			if !strict.ValidUUID(key) {
				return ErrInvalid
			}
			if err := validateStartRequest(req); err != nil {
				return err
			}
			if s.stripeAccount != "" && req.PaymentToken != payenqueue.StripeTestToken {
				return ErrInvalid
			}
			if s.Pool == nil || s.Inserter == nil {
				return ErrDependencyUnavailable
			}
			return nil
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (AcceptedPayment, idempotency.Receipt, error) {
			if req.OrderID == "" {
				return AcceptedPayment{}, idempotency.Receipt{}, ErrInvalid
			}
			accepted := AcceptedPayment{
				PaymentID:     uuid.NewV7().String(),
				ReservationID: req.ReservationID,
				OrderID:       req.OrderID,
				Status:        api.AcceptedPaymentStatusPending,
			}
			candidateReceipt, err := paymentReceipt.Encode(req.storedIntent(), accepted)
			if err != nil {
				return AcceptedPayment{}, idempotency.Receipt{}, ErrInvalid
			}
			return accepted, candidateReceipt, nil
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, accepted AcceptedPayment) error {
			return s.startPaymentTx(ctx, tx, actor, accepted.PaymentID, req)
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (AcceptedPayment, error) {
			return s.replay(ctx, db, actor, saved, req)
		},
	})
}

func (s *Service) startPaymentTx(ctx context.Context, tx pgx.Tx, actor Actor, paymentID string, req StartRequest) error {
	payBySec := cmp.Or(req.PayBySeconds, defaultPayBySeconds)
	spec := payenqueue.Spec{
		PaymentID:     paymentID,
		TenantID:      actor.TenantID,
		PrincipalID:   actor.PrincipalID,
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
		PaymentToken:  req.PaymentToken,
		PayBy:         time.Now().UTC().Add(time.Duration(payBySec) * time.Second),
	}
	var err error
	if s.stripeAccount != "" {
		_, err = payenqueue.StartStripeTx(ctx, tx, s.Inserter, spec, s.stripeAccount)
	} else {
		_, err = payenqueue.StartTx(ctx, tx, s.Inserter, spec)
	}
	switch {
	case errors.Is(err, payenqueue.ErrReservationPaymentExists):
		return ErrConflict
	case errors.Is(err, payenqueue.ErrInvalid):
		return ErrInvalid
	default:
		return err
	}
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
	return s.db().Read(ctx, "read", func(conn *pgx.Conn) (PaymentView, error) {
		p, err := paymentstate.Current(ctx, conn, paymentID, actor.TenantID, actor.PrincipalID)
		if err != nil {
			return PaymentView{}, err
		}
		return PaymentView{
			PaymentID: paymentID, ReservationID: p.ReservationID, OrderID: p.OrderID, AmountMinor: p.AmountMinor, Currency: p.Currency,
			Status: api.PaymentStatus(p.OwnerStatus()), CreatedAt: p.CreatedAt, FinalizedAt: p.FinalizedAt,
		}, nil
	})
}

func (*Service) replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, req StartRequest) (AcceptedPayment, error) {
	accepted, err := paymentReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(accepted.PaymentID) || !strict.ValidUUID(accepted.ReservationID) ||
		accepted.Status != api.AcceptedPaymentStatusPending || (accepted.OrderID != "" && !strict.ValidUUID(accepted.OrderID)) {
		return AcceptedPayment{}, idempotency.ErrUnresolved
	}
	var stored storedIntent
	err = db.QueryRow(ctx, `SELECT reservation_id, COALESCE(order_id::text,''), amount_minor, currency
		FROM app.payments WHERE payment_id = $1 AND tenant_id = $2 AND principal_id = $3`,
		accepted.PaymentID, actor.TenantID, actor.PrincipalID).
		Scan(&stored.ReservationID, &stored.OrderID, &stored.AmountMinor, &stored.Currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return AcceptedPayment{}, ErrForbidden
	}
	if err != nil {
		return AcceptedPayment{}, err
	}
	orig, err := paymentReceipt.DecodeIntent(saved)
	if err != nil || orig.ReservationID != accepted.ReservationID || orig.OrderID != accepted.OrderID ||
		orig.ReservationID != stored.ReservationID || orig.OrderID != "" && orig.OrderID != stored.OrderID ||
		orig.AmountMinor <= 0 || !payenqueue.ValidCurrency(orig.Currency) || orig.AmountMinor != stored.AmountMinor || orig.Currency != stored.Currency {
		return AcceptedPayment{}, idempotency.ErrUnresolved
	}
	if orig != req.storedIntent() {
		return AcceptedPayment{}, idempotency.ErrMismatch
	}
	return accepted, nil
}

var paymentReceipt = idempotency.JSON[storedIntent, AcceptedPayment]{ComparisonVersion: comparisonV1, ResponseVersion: responseV1, HTTPStatus: http.StatusAccepted}

func (req StartRequest) storedIntent() storedIntent {
	return storedIntent{
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
	}
}

func validateStartRequest(req StartRequest) error {
	if !strict.ValidUUID(req.ReservationID) || req.AmountMinor <= 0 || !payenqueue.ValidCurrency(req.Currency) {
		return ErrInvalid
	}
	if req.OrderID != "" && !strict.ValidUUID(req.OrderID) {
		return ErrInvalid
	}
	if !payenqueue.ValidPaymentToken(req.PaymentToken) {
		return ErrInvalid
	}
	if req.PayBySeconds < 0 || req.PayBySeconds > maxPayBySeconds {
		return ErrInvalid
	}
	return nil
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
