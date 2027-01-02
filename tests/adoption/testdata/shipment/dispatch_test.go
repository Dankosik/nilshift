//go:build integration

package shipment

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func TestVerifiedDispatch(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	config := func(role string) postgres.Config {
		raw, err := os.ReadFile(role + ".json")
		check(err)
		var cfg postgres.Config
		check(json.Unmarshal(raw, &cfg))
		return cfg
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer, err := postgres.NewPool(ctx, "dispatch", config("app"))
	check(err)
	defer writer.Close()
	var dispatch func(context.Context, pgx.Tx, string, int64) error
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		dispatch, err = Attach(scope, writer)
		return err
	})
	check(err)
	check(life.CheckAccess(ctx))
	record := func(parcels int64) error {
		return pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return dispatch(ctx, tx, "van-7", parcels) })
	}
	if err := record(0); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("empty shipment returned %v", err)
	}
	check(record(7))
	if record(7) == nil {
		t.Fatal("duplicate shipment accepted")
	}
	var original outbox.PublishEvent
	check(writer.QueryRow(ctx, "SELECT args FROM app.river_job").Scan(&original))
	id, body, err := event.Decode(original.Data)
	check(err)
	if id.Entity != "van-7" || id.ID != original.EventID || !bytes.Equal(body, []byte{8, 7}) {
		t.Fatal("wrong shipment")
	}
	_, err = writer.Exec(ctx, `INSERT INTO app.river_job(args,kind,queue,max_attempts)
		SELECT args,kind,queue,max_attempts FROM app.river_job`)
	check(err)
	worker, err := postgres.NewWorkerPool(ctx, "dispatch", config("worker"))
	check(err)
	defer worker.Close()
	monitor, err := worker.Acquire(ctx)
	check(err)
	defer monitor.Release()
	setup := relay.Setup{MaxWorkers: 1, Verify: relay.Bound(dispatched, lookup)}
	var sent atomic.Int32
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		reg := setup.Registry(worker, func(_ context.Context, stream string, m *nats.Msg) (*js.PubAck, error) {
			if stream != "SHIPMENTS" || m.Subject != "dispatch.shipped.v1" || m.Header.Get(js.MsgIDHeader) != id.ID || !bytes.Equal(m.Data, original.Data) {
				t.Error("publication changed")
			}
			if sent.Add(1) == 1 {
				return nil, context.DeadlineExceeded
			}
			return &js.PubAck{Stream: stream, Sequence: 71, Duplicate: true}, nil
		})
		done <- jobs.Run(run, worker, reg)
	}()
	defer func() {
		stop()
		check(<-done)
	}()
	const verified = `SELECT count(*)=2
		AND count(*) FILTER (WHERE state='completed' AND attempt=2 AND errors[1]->>'error'='publication_unconfirmed'
			AND metadata->'publication'->>'sequence'='71' AND metadata->'publication'->>'duplicate'='true')=1
		AND count(*) FILTER (WHERE state='cancelled' AND attempt=1 AND errors[1]->>'error' LIKE '%publication_mismatch%')=1
		FROM app.river_job`
	wait, cancelWait := context.WithTimeout(ctx, 15*time.Second)
	defer cancelWait()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		var ready bool
		check(monitor.QueryRow(wait, verified).Scan(&ready))
		if ready {
			break
		}
		select {
		case <-wait.Done():
			t.Fatalf("waiting for confirmed dispatch and cancelled duplicate: %v", wait.Err())
		case <-ticker.C:
		}
	}
	if sent.Load() != 2 {
		t.Fatalf("got %d sends, want two attempts of the original job", sent.Load())
	}
}
