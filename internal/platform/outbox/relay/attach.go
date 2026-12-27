package relay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
)

type Config struct {
	jobs.Config `yaml:",inline"`
	JetStream   jetstream.Config `yaml:"JetStream"`
}

type Setup struct {
	Owner       string
	ServiceName string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Verify      Verify
	Register    func(*Worker) *jobs.Registry
}

func (s Setup) Command(file string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner: s.Owner, ServiceName: s.ServiceName, ConfigFile: file,
		CheckAccess: s.CheckAccess, Assemble: s.attach, FailureReason: reason,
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
	if s.Register == nil || s.Verify == nil {
		return nil, jobs.ErrRegistry
	}
	var client *jetstream.Client
	r := s.Register(&Worker{Pool: pool, Verify: s.Verify, Publish: func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
		return client.JS.PublishMsg(ctx, msg, js.WithExpectStream(stream), js.WithRetryAttempts(0))
	}})
	if r == nil || r.Connect != nil {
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
