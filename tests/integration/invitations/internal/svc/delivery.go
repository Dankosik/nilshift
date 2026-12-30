package svc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/invitations/notice"
)

type (
	EnqueueTx     = func(context.Context, pgx.Tx, string) error
	EnqueueMailTx = func(context.Context, pgx.Tx, notice.Mail) error
)

type Profile func(*proc.Scope, *pgxpool.Pool) (Invitations, error)

func NoDelivery(_ *proc.Scope, pool *pgxpool.Pool) (Invitations, error) {
	return Invitations{DB: pool}, nil
}

func WithDelivery(attach func(*proc.Scope, *pgxpool.Pool) (EnqueueTx, error)) Profile {
	return withProducer(attach, func(inv *Invitations, enqueue EnqueueTx) {
		inv.enqueueDeliveryTx = enqueue
	})
}

func WithMail(attach func(*proc.Scope, *pgxpool.Pool) (EnqueueMailTx, error)) Profile {
	return withProducer(attach, func(inv *Invitations, enqueue EnqueueMailTx) {
		inv.enqueueMailTx = enqueue
		inv.enqueueDeliveryTx = func(ctx context.Context, tx pgx.Tx, id string) error {
			return enqueue(ctx, tx, notice.Initial(id))
		}
	})
}

func withProducer[T any](
	attach func(*proc.Scope, *pgxpool.Pool) (func(context.Context, pgx.Tx, T) error, error),
	bind func(*Invitations, func(context.Context, pgx.Tx, T) error),
) Profile {
	return func(extra *proc.Scope, pool *pgxpool.Pool) (Invitations, error) {
		if attach == nil {
			return Invitations{}, proc.ErrRegistration
		}
		enqueue, err := attach(extra, pool)
		if err != nil {
			return Invitations{}, err
		}
		if enqueue == nil {
			return Invitations{}, proc.ErrRegistration
		}
		inv := Invitations{DB: pool}
		bind(&inv, enqueue)
		return inv, nil
	}
}

func (inv Invitations) ProfileChecks(life *proc.Scope, resend bool) (postgres.Checks, error) {
	checks := inv.Checks()
	if !resend {
		return checks, nil
	}
	checks.Schema = inv.CheckSchemaWithResend
	return checks, life.Require(inv.CheckResendAccess)
}

func (p Profile) Open(startup context.Context, pool *pgxpool.Pool) (Invitations, *proc.Resources, error) {
	if p == nil || pool == nil {
		return Invitations{}, nil, proc.ErrRegistration
	}
	return proc.Open(startup, time.Second, func(ctx context.Context, life *proc.Scope) (Invitations, error) {
		inv, err := p(life, pool)
		if err != nil {
			return Invitations{}, err
		}
		if inv.DB == nil {
			return Invitations{}, proc.ErrRegistration
		}
		checks, err := inv.ProfileChecks(life, inv.enqueueMailTx != nil)
		if err != nil {
			return Invitations{}, err
		}
		if err := checks.Schema(ctx); err != nil {
			return Invitations{}, err
		}
		return inv, life.Require(checks.Access)
	})
}
