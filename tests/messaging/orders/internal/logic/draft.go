package logic

import (
	"context"
	"errors"
	"sync"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/contract/rpc/gen/catalogv1"
	"example.com/backend/tests/messaging/orders/internal/repository"
)

var (
	ErrConflict     = errors.New("offer changed")
	ErrInvalidReply = errors.New("invalid catalog reply")
)

type Drafts struct {
	Store   repository.Store
	Catalog catalogv1.CatalogServiceClient
	active  sync.Map
}

func (d *Drafts) Create(ctx context.Context, req repository.Request, canOrder func(uuid.UUID) bool) (repository.Response, error) {
	scope := idempotency.Scope{TenantID: req.TenantID, PrincipalID: req.PrincipalID, Operation: repository.CreateOperation, Key: req.Key}
	obs := command.Observation{LogMessage: "create draft", Denied: []error{repository.ErrForbidden}, Unknown: repository.ErrUnknown, Unavailable: repository.ErrUnavailable}
	result, _, err := command.Observe(ctx, scope, obs, func(ctx context.Context) (repository.Response, idempotency.Outcome, error) {
		product, ok := strict.ParseUUID(req.Intent.ProductID)
		if !ok || canOrder == nil || !canOrder(product) {
			return repository.Response{}, "", repository.ErrForbidden
		}
		result, outcome, err := d.create(ctx, req)
		if mismatch, ok := errors.AsType[*repository.MismatchError](err); ok {
			if !canOrder(mismatch.SavedProduct) {
				return repository.Response{}, "", repository.ErrForbidden
			}
			return repository.Response{}, "", idempotency.ErrMismatch
		}
		return result, outcome, err
	})
	return result, err
}

func (d *Drafts) create(ctx context.Context, req repository.Request) (repository.Response, idempotency.Outcome, error) {
	if saved, found, err := d.Store.Lookup(ctx, req); err != nil || found {
		return saved, idempotency.OutcomeReplayed, err
	}
	if _, present := d.active.LoadOrStore(req, struct{}{}); present {
		return repository.Response{}, "", idempotency.ErrInProgress
	}
	defer d.active.Delete(req)
	if err := d.offer(ctx, req.Intent); err != nil {
		if ctx.Err() != nil {
			return repository.Response{}, "", ctx.Err()
		}
		if saved, found, lookupErr := d.Store.Lookup(ctx, req); lookupErr != nil || found {
			return saved, idempotency.OutcomeReplayed, lookupErr
		}
		return repository.Response{}, "", err
	}
	return d.Store.Save(ctx, req)
}

func (d *Drafts) offer(ctx context.Context, intent repository.Intent) error {
	stage, cancel := rpcclient.WithReserve(ctx, repository.DraftBudget().Reserve())
	defer cancel()
	if err := stage.Err(); err != nil {
		return err
	}
	reply, err := d.Catalog.GetOffer(stage, &catalogv1.GetOfferRequest{ProductId: intent.ProductID})
	if err != nil {
		if status.Code(err) == codes.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return repository.ErrUnavailable
	}
	if reply.GetProductId() != intent.ProductID || reply.AmountMinor == nil || reply.GetAmountMinor() < 0 ||
		reply.GetCurrency() != "USD" || reply.GetOfferRevision() < 1 {
		return ErrInvalidReply
	}
	if reply.GetAmountMinor() != intent.AmountMinor || reply.GetCurrency() != intent.Currency || reply.GetOfferRevision() != intent.OfferRevision {
		return ErrConflict
	}
	return nil
}
