// Package relay implements River workers and managed runners that verify
// committed outbox publications and relay them to JetStream with deduplication.
package relay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/proc"
)

// Config configures the outbox relay River worker and its mTLS JetStream client.
type Config struct {
	jobs.Config `yaml:",inline"`
	JetStream   jetstream.Config `yaml:"JetStream"`
}

// Setup configures an outbox relay worker registry and managed process command.
type Setup struct {
	Owner       string
	ServiceName string
	// CheckAccess optionally verifies product read privileges needed by Verify.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// Verify validates each opened outbox publication before it is published to JetStream.
	Verify Verify
	// MaxWorkers sets River worker concurrency for PublishEvent jobs; must be >= 1.
	MaxWorkers int
	// Configure optionally customizes the built jobs.Registry and Worker.
	Configure func(*jobs.Registry, *Worker)
}

func (s Setup) valid() bool {
	return s.MaxWorkers >= 1 && s.Verify != nil
}

// Registry builds a jobs.Registry with attempt guarding, optional access
// checks, and the outbox relay Worker bound to pool and publish.
func (s Setup) Registry(pool *pgxpool.Pool, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) *jobs.Registry {
	r := jobs.NewRegistry()
	r.RequireAttemptGuard()
	if s.CheckAccess != nil {
		r.Require(func(ctx context.Context) error { return s.CheckAccess(ctx, pool) })
	}
	w := &Worker{Pool: pool, Verify: s.Verify, Publish: publish}
	jobs.RegisterWorker(r, s.MaxWorkers, w)
	if s.valid() && s.Configure != nil {
		s.Configure(r, w)
	}
	return r
}

// Command returns a managed jobs.Command that opens JetStream on connect,
// gates readiness on client.Ready, and drains JetStream on shutdown.
func (s Setup) Command(file string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner: s.Owner, ServiceName: s.ServiceName, ConfigFile: file,
		Assemble: s.attach, FailureReason: reason,
	}
}

func reason(err error) string {
	if diagnostic, ok := jobs.KnownStartupReason(err); ok {
		if errors.Is(diagnostic.LifecycleError, proc.ErrCleanup) && errors.Is(err, jetstream.ErrDrain) {
			return jetstream.ErrDrain.Error()
		}
		return diagnostic.Text
	}
	if errors.Is(err, jetstream.ErrPermission) {
		return jetstream.ErrPermission.Error()
	}
	if errors.Is(err, jetstream.ErrUnavailable) {
		return jetstream.ErrUnavailable.Error()
	}
	if errors.Is(err, jetstream.ErrDrain) {
		return jetstream.ErrDrain.Error()
	}
	return jobs.ErrStartup.Error()
}

func (s Setup) attach(_ context.Context, pool *pgxpool.Pool, c Config, life *proc.Scope) (*jobs.Registry, error) {
	if !s.valid() {
		return nil, jobs.ErrRegistry
	}
	var client *jetstream.Client
	r := s.Registry(pool, func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
		return client.Publish(ctx, stream, msg)
	})
	if r.Connect != nil {
		return nil, jobs.ErrRegistry
	}
	if err := life.OnClose(func(ctx context.Context) error {
		if client == nil {
			return nil
		}
		return client.DrainBounded(ctx)
	}); err != nil {
		return nil, err
	}
	r.Connect = func(ctx context.Context) error {
		var err error
		client, err = jetstream.Open(ctx, c.JetStream)
		return err
	}
	ready := r.Ready
	r.Ready = func(ctx context.Context) bool { return client.Ready() && (ready == nil || ready(ctx)) }
	return r, nil
}
