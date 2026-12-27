package runner

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/service/configerr"
)

type Ordered struct {
	Owner       string
	ServiceName string
	Stream      string
	Subject     string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Flow        func() (inbox.Handler, error)
}

func (o Ordered) Run(ctx context.Context, cfg Config) error { return o.subscriber().Run(ctx, cfg) }
func (o Ordered) Main(defaultConfig string)                 { o.subscriber().Main(defaultConfig) }

func (o Ordered) subscriber() Subscriber {
	s := Subscriber{Owner: o.Owner, ServiceName: o.ServiceName, Stream: o.Stream, Subject: o.Subject, CheckAccess: o.CheckAccess}
	if o.Flow != nil {
		s.ordered = func(ctx context.Context, pool *pgxpool.Pool, cfg Config, subscriber *inbox.Subscriber) (receive, error) {
			h, err := o.Flow()
			if err != nil {
				return nil, err
			}
			if !h.Ordered() {
				return nil, configerr.ErrAssembly
			}
			if err := h.CheckOrderedAccess(ctx, pool); err != nil {
				return nil, err
			}
			r := inbox.Reconciler{Pool: pool, Handler: h, LogicalConsumer: cfg.LogicalConsumer, Stream: o.Stream, Generation: cfg.Generation}
			return func(ctx context.Context, consumer js.Consumer) error {
				group, work := errgroup.WithContext(ctx)
				group.Go(func() error { return r.Run(work) })
				group.Go(func() error { return subscriber.Run(work, consumer, cfg.LogicalConsumer, cfg.Generation, h) })
				return group.Wait()
			}, nil
		}
	}
	return s
}
