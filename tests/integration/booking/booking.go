package booking

import (
	"context"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/pagination/cursor"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/booking/internal/handler"
	"example.com/backend/tests/integration/booking/internal/pages"
	"example.com/backend/tests/integration/booking/internal/svc"
)

type Delivery = svc.Delivery

var errConfig = configerr.New("booking")

type Config struct {
	bearerapi.Config `yaml:",inline"`
	CursorKeyFiles   []string `yaml:"CursorKeyFiles"`
}

func (c Config) Validate() error {
	if len(c.CursorKeyFiles) == 0 || slices.Contains(c.CursorKeyFiles, "") {
		return errConfig.Field("CursorKeyFiles", configerr.Required)
	}
	return nil
}

func (c Config) cursors() (*cursor.Codec[uuid.UUID, pages.Binding], error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	keys := make([][]byte, len(c.CursorKeyFiles))
	for i, file := range c.CursorKeyFiles {
		key, err := regfile.Read(file, cursor.KeySize)
		if err != nil {
			return nil, errConfig.File("CursorKeyFiles", err, regfile.ErrTooLarge)
		}
		keys[i] = key
	}
	codec, err := cursor.New[uuid.UUID, pages.Binding](pages.MaxTokenLength, keys...)
	if err != nil {
		return nil, errConfig.Field("CursorKeyFiles", configerr.Invalid)
	}
	return codec, nil
}

func Prepare(delivery *Delivery) bearerapi.Prepare[Config] {
	return func(c Config, extra *proc.Scope) (bearerapi.BuildAPI, error) {
		codec, err := c.cursors()
		if err != nil {
			return nil, err
		}
		return func(pool *pgxpool.Pool) (bearerapi.API, error) {
			reservations, err := svc.NewReservations(extra, pool, delivery)
			if err != nil {
				return bearerapi.API{}, err
			}
			list, err := pages.NewReservations(reservations, codec)
			if err != nil {
				return bearerapi.API{}, err
			}
			routes := handler.Routes(&svc.ServiceContext{
				Reservations: reservations,
				MaxBytes:     c.MaxBytes,
				Customer: func(ctx context.Context) (uuid.UUID, error) {
					caller, ok := identity.Caller(ctx)
					if !ok {
						return uuid.Nil(), identity.ErrInvalid
					}
					return svc.CustomerID(ctx, pool, caller.Issuer, caller.Subject)
				},
			}, list)
			return bearerapi.API{Routes: routes, Schema: reservations.CheckSchema, Access: reservations.CheckAccess}, nil
		}, nil
	}
}
