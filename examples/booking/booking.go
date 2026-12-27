package booking

import (
	"context"
	"net/http"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/pages"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/cursor"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service/configerr"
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
		key, err := regfile.Read(file, 32)
		if err != nil {
			return nil, errConfig.Field("CursorKeyFiles", configerr.FileReason(err, regfile.ErrTooLarge))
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
	return func(c Config, _ *proc.Scope) (bearerapi.Mount[Config], error) {
		codec, err := c.cursors()
		if err != nil {
			return nil, err
		}
		return func(mux *http.ServeMux, pool *pgxpool.Pool, c Config, extra *proc.Scope) (bearerapi.Checks, error) {
			reservations, err := svc.NewReservations(extra, pool, delivery)
			if err != nil {
				return bearerapi.Checks{}, err
			}
			list := pages.Reservations{Store: reservations, Cursors: codec}
			handler.Mount(mux, &svc.ServiceContext{
				Reservations: reservations,
				MaxBytes:     c.MaxBytes,
				Customer: func(ctx context.Context) (uuid.UUID, error) {
					caller, ok := identity.Caller(ctx)
					if !ok {
						return uuid.Nil(), identity.ErrInvalid
					}
					return svc.CustomerID(ctx, pool, caller.Issuer, caller.Subject)
				},
			}, list.List)
			return bearerapi.Checks{Schema: reservations.CheckSchema, Access: reservations.CheckAccess}, nil
		}, nil
	}
}
