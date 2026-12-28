package relay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	JetStream jetstream.Config  `yaml:"JetStream"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

type Setup struct {
	Owner       string
	ServiceName string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Verify      Verify
	MaxWorkers  int
	Configure   func(*jobs.Registry, *Worker)
}

func (s Setup) valid() bool {
	return s.MaxWorkers >= 1 && s.Verify != nil
}

func (s Setup) Registry(pool *pgxpool.Pool, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) *jobs.Registry {
	r := jobs.NewRegistry()
	if !s.valid() {
		r.Require(nil)
		return r
	}
	if s.CheckAccess != nil {
		r.Require(func(ctx context.Context) error { return s.CheckAccess(ctx, pool) })
	}
	w := &Worker{Pool: pool, Verify: s.Verify, Publish: publish}
	jobs.Register(r, outbox.Queue, s.MaxWorkers, w)
	if s.Configure != nil {
		s.Configure(r, w)
	}
	return r
}

func (s Setup) Command(file string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner: s.Owner, ServiceName: s.ServiceName, ConfigFile: file,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
		Assemble:  s.attach, FailureReason: reason,
	}
}

func reason(err error) string {
	if diagnostic, ok := jobs.KnownStartupReason(err); ok {
		if errors.Is(diagnostic.LifecycleError, proc.ErrCleanup) && errors.Is(err, jetstream.ErrDrain) {
			return jetstream.ErrDrain.Error()
		}
		return diagnostic.Text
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
		return client.JS.PublishMsg(ctx, msg, js.WithExpectStream(stream), js.WithRetryAttempts(0))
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
	r.Ready = func(ctx context.Context) bool { return client.Conn.IsConnected() && (ready == nil || ready(ctx)) }
	return r, nil
}
