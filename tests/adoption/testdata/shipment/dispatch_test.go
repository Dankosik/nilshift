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
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/fixtures/pgtest"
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
	var dispatch func(context.Context, pgx.Tx, event.Message) error
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		dispatch, err = Attach(scope, writer)
		return err
	})
	check(err)
	check(life.CheckAccess(ctx))
	id := uuid.NewV7().String()
	msg, err := dispatched.Encode(id, "van-7", 1, time.Now(), []byte{8, 7})
	check(err)
	wrong := msg
	wrong.Subject = "dispatch.cancelled.v1"
	record := func(m event.Message) error {
		return pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return dispatch(ctx, tx, m) })
	}
	if err := record(wrong); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong contract returned %v", err)
	}
	check(record(msg))
	if record(msg) == nil {
		t.Fatal("duplicate shipment accepted")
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
	reg := jobs.NewRegistry()
	var sent atomic.Int32
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		jobs.Register(reg, outbox.Queue, 1, &relay.Worker{Pool: worker, Verify: Verify, Publish: func(_ context.Context, stream string, m *nats.Msg) (*js.PubAck, error) {
			if stream != "SHIPMENTS" || m.Subject != msg.Subject || m.Header.Get(js.MsgIDHeader) != id || !bytes.Equal(m.Data, msg.Data) {
				t.Error("publication changed")
			}
			if sent.Add(1) == 1 {
				return nil, context.DeadlineExceeded
			}
			return &js.PubAck{Stream: stream, Sequence: 71, Duplicate: true}, nil
		}})
		done <- jobs.Run(run, worker, reg)
	}()
	defer func() {
		stop()
		check(<-done)
	}()
	pgtest.AwaitSQL(t, monitor.Conn(), 15*time.Second, 25*time.Millisecond, `SELECT count(*)=2
		AND count(*) FILTER (WHERE state='completed' AND attempt=2 AND errors[1]->>'error'='publication_unconfirmed'
			AND metadata->'publication'->>'sequence'='71' AND metadata->'publication'->>'duplicate'='true')=1
		AND count(*) FILTER (WHERE state='cancelled' AND attempt=1 AND errors[1]->>'error'='JobCancelError: publication_mismatch')=1
		FROM app.river_job`)
	if sent.Load() != 2 {
		t.Fatalf("got %d sends, want two attempts of the original job", sent.Load())
	}
}
