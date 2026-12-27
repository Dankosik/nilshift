package runner

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

type Ordered struct {
	Owner        string
	ServiceName  string
	Stream       string
	Subject      string
	CheckAccess  func(context.Context, *pgxpool.Pool) error
	Flow         func() (inbox.Handler, error)
	BeforeIntake worker.BeforeIntake
}

type orderedReceiver struct {
	run   func(context.Context, js.Consumer, *worker.Readiness) error
	check func(context.Context, *pgxpool.Pool) error
}

func (o Ordered) Run(ctx context.Context, cfg Config) error { return o.subscriber().Run(ctx, cfg) }
func (o Ordered) Main(defaultConfig string)                 { o.subscriber().Main(defaultConfig) }

func (o Ordered) subscriber() Subscriber {
	s := Subscriber{Owner: o.Owner, ServiceName: o.ServiceName, Stream: o.Stream, Subject: o.Subject, CheckAccess: o.CheckAccess, BeforeIntake: o.BeforeIntake}
	if o.Flow != nil {
		s.ordered = func(pool *pgxpool.Pool, cfg Config, subscriber *inbox.Subscriber) (orderedReceiver, error) {
			h, err := o.Flow()
			if err != nil {
				return orderedReceiver{}, err
			}
			if !h.Ordered() {
				return orderedReceiver{}, configerr.ErrAssembly
			}
			r := inbox.Reconciler{Pool: pool, Handler: h, LogicalConsumer: cfg.LogicalConsumer, Stream: o.Stream, Generation: cfg.Generation}
			run := func(ctx context.Context, consumer js.Consumer, signal *worker.Readiness) error {
				group, work := errgroup.WithContext(ctx)
				group.Go(func() error {
					defer signal.Close()
					return r.Run(work)
				})
				group.Go(func() error { return subscriber.Run(work, consumer, cfg.LogicalConsumer, cfg.Generation, h) })
				return group.Wait()
			}
			return orderedReceiver{run: run, check: h.CheckOrderedAccess}, nil
		}
	}
	return s
}
