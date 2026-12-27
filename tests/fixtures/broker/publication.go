//go:build integration

package broker

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/worker"
)

func ID(t testing.TB, m event.Message) string {
	t.Helper()
	id, err := event.Parse(m)
	if err != nil {
		t.Fatal(err)
	}
	return id.ID
}

func Message(job outbox.PublishEvent) (event.Message, error) {
	id, _, err := event.Decode(job.Data)
	if err != nil || id.ID != job.EventID {
		return event.Message{}, outbox.ErrInvalid
	}
	return event.Message{Subject: id.Subject, Data: job.Data}, nil
}

func Send(ctx context.Context, c *jetstream.Client, stream string, m event.Message) (*js.PubAck, error) {
	id, err := event.Parse(m)
	if err != nil {
		return nil, err
	}
	return c.JS.Publish(ctx, m.Subject, m.Data, js.WithMsgID(id.ID), js.WithExpectStream(stream), js.WithRetryAttempts(0))
}

func Publish(c *jetstream.Client) func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
	return func(ctx context.Context, stream string, m *nats.Msg) (*js.PubAck, error) {
		return c.JS.PublishMsg(ctx, m, js.WithExpectStream(stream), js.WithRetryAttempts(0))
	}
}

func RunRelay(ctx context.Context, pool *pgxpool.Pool, s relay.Setup, before worker.BeforeIntake, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) error {
	r := s.Register(&relay.Worker{Pool: pool, Verify: s.Verify, Publish: publish})
	if s.CheckAccess != nil {
		r.CheckAccess = func(ctx context.Context) error { return s.CheckAccess(ctx, pool) }
	}
	return (jobs.Runner{BeforeIntake: before}).Run(ctx, pool, r)
}
