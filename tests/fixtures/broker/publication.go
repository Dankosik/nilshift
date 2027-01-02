//go:build integration

package broker

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/internal/platform/messaging/outbox/relay"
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
	msg := nats.NewMsg(m.Subject)
	msg.Data = m.Data
	msg.Header.Set(js.MsgIDHeader, id.ID)
	return c.Publish(ctx, stream, msg)
}

func RunRelay(ctx context.Context, pool *pgxpool.Pool, s relay.Setup, before worker.BeforeIntake, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) error {
	r := s.Registry(pool, publish)
	return (jobs.Runner{BeforeIntake: before}).Run(ctx, pool, r)
}
