package relay

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
)

func ContractOnly[P proto.Message](route outbox.Route[P]) Verify {
	if !route.Valid() {
		return nil
	}
	return func(_ context.Context, _ *pgxpool.Pool, pub outbox.Publication) error {
		if pub.Stream != route.Stream {
			return outbox.ErrInvalid
		}
		if _, err := route.Contract.DecodePayload(pub.Identity, pub.Payload); err != nil {
			return outbox.ErrInvalid
		}
		return nil
	}
}

func Bound[P proto.Message](route outbox.Route[P], lookup func(context.Context, *pgxpool.Pool, event.Identity) pgx.Row) Verify {
	validate := ContractOnly(route)
	if validate == nil || lookup == nil {
		return nil
	}
	return func(ctx context.Context, pool *pgxpool.Pool, pub outbox.Publication) error {
		if err := validate(ctx, pool, pub); err != nil {
			return err
		}
		stored, err := outbox.ReadRef(lookup(ctx, pool, pub.Identity))
		if err != nil {
			return err
		}
		if stored != pub.Ref {
			return outbox.ErrInvalid
		}
		return nil
	}
}
