// Package payenqueue accepts idempotent payment requests, inserts app.payments
// rows atomically with River settlement jobs, and enqueues reconciliation jobs
// for both standard and test-mode Stripe profiles.
package payenqueue

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

// Producer enqueues payment settlement jobs into PostgreSQL and River for
// either the standard payments profile or a test-mode Stripe account.
type Producer struct {
	client        *river.Client[pgx.Tx]
	stripeAccount string
}

// NewProducer constructs a Producer targeting the standard payments database
// and payment_settle_v1 queue.
func NewProducer() (*Producer, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &Producer{client: client}, nil
}

// NewStripeProducer constructs a test-mode Stripe Producer bound to accountID
// on the paystripe database. It accepts only StripeTestToken.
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

// Valid reports whether p was initialized with a River inserter.
func (p *Producer) Valid() bool {
	return p != nil && p.client != nil
}

// CheckAccess verifies database ownership, test-mode Stripe profile checks (if
// configured), River insert access, and app.payments INSERT privileges on pool.
func (p *Producer) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if !p.Valid() {
		return configerr.ErrAssembly
	}
	profile := "current_database() = '" + paymentstate.Owner + "'"
	if p.stripeAccount != "" {
		if err := paymentstate.CheckStripe(ctx, pool, p.stripeAccount); err != nil {
			return err
		}
		profile = "has_column_privilege('app.payments', 'stripe_account', 'INSERT')"
	}
	return postgres.CheckWriteAccess(ctx, pool, profile+" AND "+InsertAccessSQL)
}

// AcceptsToken reports whether token is valid for p's profile (requiring
// StripeTestToken for Stripe test-mode producers).
func (p *Producer) AcceptsToken(token string) bool {
	return p.Valid() && p.validToken(token)
}

func (p *Producer) validToken(token string) bool {
	if p != nil && p.stripeAccount != "" {
		return token == StripeTestToken
	}
	return validPaymentToken(token)
}

// StartTx inserts an app.payments row and matching River settlement job inside
// tx according to p's profile, returning the payment UUID.
func (p *Producer) StartTx(ctx context.Context, tx pgx.Tx, spec Spec) (string, error) {
	if !p.Valid() {
		return "", ErrInvalid
	}
	if p.stripeAccount != "" {
		return StartStripeTx(ctx, tx, p.client, spec, p.stripeAccount)
	}
	return StartTx(ctx, tx, p.client, spec)
}
