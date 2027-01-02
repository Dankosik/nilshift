//go:build integration

package main

import (
	"context"
	"os"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/tests/messaging/orders/internal/relayworker"
)

func main() {
	setup := relayworker.Relay()
	configure := setup.Configure
	setup.Configure = func(r *jobs.Registry, worker *relay.Worker) {
		configure(r, worker)
		publish := worker.Publish
		worker.Publish = func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
			if err := barrier(ctx, "RELAY_BEFORE_PUBLISH_FILE"); err != nil {
				return nil, err
			}
			ack, err := publish(ctx, stream, msg)
			if err != nil {
				return nil, err
			}
			return ack, barrier(ctx, "RELAY_PUBACK_FILE")
		}
	}
	setup.Command(relayworker.ConfigFile).Main()
}

func barrier(ctx context.Context, name string) error {
	if path := os.Getenv(name); path != "" {
		if err := os.WriteFile(path, []byte("reached\n"), 0o600); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}
