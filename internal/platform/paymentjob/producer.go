package payenqueue

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

type Producer struct {
	client        *river.Client[pgx.Tx]
	stripeAccount string
}

func NewProducer() (*Producer, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &Producer{client: client}, nil
}

func NewStripeProducer(accountID string) (*Producer, error) {
	if accountID == "" {
		return nil, ErrInvalid
	}
	p, err := NewProducer()
	if err != nil {
		return nil, err
	}
	p.stripeAccount = accountID
	return p, nil
}

func (p *Producer) Valid() bool {
	return p != nil && p.client != nil
}

func (p *Producer) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if !p.Valid() {
		return configerr.ErrAssembly
	}
	profile := "current_database()='" + paymentstate.Owner + "'"
	if p.stripeAccount != "" {
		if err := paymentstate.CheckStripe(ctx, pool, p.stripeAccount); err != nil {
			return err
		}
		profile = "has_column_privilege('app.payments','stripe_account','INSERT')"
	}
	return postgres.CheckWriteAccess(ctx, pool, profile+" AND "+InsertAccessSQL)
}

func (p *Producer) AcceptsToken(token string) bool {
	return p.Valid() && p.validToken(token)
}

func (p *Producer) validToken(token string) bool {
	if p != nil && p.stripeAccount != "" {
		return token == StripeTestToken
	}
	return ValidPaymentToken(token)
}

func (p *Producer) StartTx(ctx context.Context, tx pgx.Tx, spec Spec) (string, error) {
	if !p.Valid() {
		return "", ErrInvalid
	}
	if p.stripeAccount != "" {
		return StartStripeTx(ctx, tx, p.client, spec, p.stripeAccount)
	}
	return StartTx(ctx, tx, p.client, spec)
}
