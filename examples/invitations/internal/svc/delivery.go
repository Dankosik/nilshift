package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/notice"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/proc"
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

func WithMail(attach func(*proc.Scope, *pgxpool.Pool) (EnqueueMailTx, error), newResendsDisabled bool) Profile {
	return withProducer(attach, func(inv *Invitations, enqueue EnqueueMailTx) {
		inv.newResendsDisabled = newResendsDisabled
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

type OpenedInvitations struct {
	service   Invitations
	checks    command.Checks
	resources *proc.Resources
}

func (p Profile) Open(pool *pgxpool.Pool) (*OpenedInvitations, error) {
	if p == nil || pool == nil {
		return nil, proc.ErrRegistration
	}
	var inv Invitations
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		var err error
		inv, err = p(extra, pool)
		if err == nil && inv.DB == nil {
			return proc.ErrRegistration
		}
		return err
	})
	if err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return nil, errors.Join(err, resources.Close(ctx))
	}
	return &OpenedInvitations{service: inv, checks: inv.Checks(), resources: resources}, nil
}

func (opened *OpenedInvitations) Service() Invitations {
	if opened == nil {
		return Invitations{}
	}
	return opened.service
}

func (opened *OpenedInvitations) CheckStartup(ctx context.Context) error {
	if opened == nil || opened.resources == nil {
		return proc.ErrRegistration
	}
	if err := opened.checks.Schema(ctx); err != nil {
		return err
	}
	return opened.checkAccess(ctx)
}

func (opened *OpenedInvitations) Ready(ctx context.Context) bool {
	return opened != nil && opened.resources != nil && opened.checkAccess(ctx) == nil
}

func (opened *OpenedInvitations) checkAccess(ctx context.Context) error {
	if err := opened.checks.Access(ctx); err != nil {
		return err
	}
	return opened.resources.CheckAccess(ctx)
}

func (opened *OpenedInvitations) Close(ctx context.Context) error {
	if opened != nil && opened.resources != nil {
		return opened.resources.Close(ctx)
	}
	return nil
}
