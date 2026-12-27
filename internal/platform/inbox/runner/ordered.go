package runner

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/worker"
)

type Ordered struct {
	Owner        string
	ServiceName  string
	Stream       string
	Subject      string
	CheckAccess  func(context.Context, *pgxpool.Pool) error
	BuildHandler func() (inbox.Handler, error)
	BeforeIntake worker.BeforeIntake
}

func (o Ordered) Run(ctx context.Context, cfg Config) error { return o.subscriber().Run(ctx, cfg) }
func (o Ordered) Main(defaultConfig string)                 { o.subscriber().Main(defaultConfig) }

func (o Ordered) subscriber() Subscriber {
	return Subscriber{
		Owner: o.Owner, ServiceName: o.ServiceName, Stream: o.Stream, Subject: o.Subject,
		CheckAccess: o.CheckAccess, BeforeIntake: o.BeforeIntake, buildOrderedHandler: o.BuildHandler,
	}
}

func runOrdered(ctx context.Context, reconciler inbox.Reconciler, signal *worker.Readiness, receive func(context.Context) error) error {
	group, work := errgroup.WithContext(ctx)
	group.Go(func() error {
		defer signal.Close()
		return reconciler.Run(work)
	})
	group.Go(func() error { return receive(work) })
	return group.Wait()
}
