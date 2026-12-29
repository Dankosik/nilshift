package relay_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

func refRow(ref outbox.PublicationRef) pgx.Row {
	return stubRow{scan: func(dest ...any) error {
		if len(dest) != 3 {
			return errors.New("unexpected column count")
		}
		eventID, ok0 := dest[0].(*string)
		jobID, ok1 := dest[1].(*int64)
		digest, ok2 := dest[2].(*[]byte)
		if !ok0 || !ok1 || !ok2 {
			return errors.New("unexpected scan target")
		}
		*eventID = ref.EventID
		*jobID = ref.JobID
		*digest = append([]byte(nil), ref.Digest[:]...)
		return nil
	}}
}

func errRow(err error) pgx.Row {
	return stubRow{scan: func(...any) error { return err }}
}

func TestValidateRoute(t *testing.T) {
	const subject event.Subject = "meters.reading.v1"
	route := outbox.Route[*wrapperspb.Int64Value]{
		Stream: "METERS",
		Contract: event.Proto(subject, func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
			return o.Entity == "meter" && o.Revision == 1 && p.GetValue() > 0
		}),
	}
	if relay.Validate(outbox.Route[*wrapperspb.Int64Value]{Stream: "bad.stream", Contract: route.Contract}) != nil {
		t.Fatal("accepted invalid stream route")
	}
	if relay.Validate(outbox.Route[*wrapperspb.Int64Value]{Stream: "METERS"}) != nil {
		t.Fatal("accepted empty contract route")
	}

	verify := relay.Validate(route)
	if verify == nil {
		t.Fatal("rejected valid route")
	}
	pool := postgrestest.ClosedPool(t)
	now := time.Now().UTC()
	id := uuid.NewV7().String()

	validMsg, err := route.Contract.Encode(id, event.Occurrence{Entity: "meter", Revision: 1, OccurredAt: now}, &wrapperspb.Int64Value{Value: 7})
	if err != nil {
		t.Fatal(err)
	}
	validArgs := outbox.PublishEvent{Stream: "METERS", EventID: id, Data: validMsg.Data}
	validPub, err := validArgs.Open(5)
	if err != nil {
		t.Fatal(err)
	}
	if err := verify(t.Context(), pool, validPub); err != nil {
		t.Fatalf("rejected valid publication: %v", err)
	}

	domainInvalidMsg, err := subject.EncodeProto(id, "meter", 1, now, &wrapperspb.Int64Value{Value: -1})
	if err != nil {
		t.Fatal(err)
	}
	corruptPayloadMsg, err := subject.Encode(id, "meter", 1, now, []byte{255})
	if err != nil {
		t.Fatal(err)
	}
	wrongSubjectMsg, err := event.Subject("meters.other.v1").EncodeProto(id, "meter", 1, now, &wrapperspb.Int64Value{Value: 7})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args outbox.PublishEvent
	}{
		{name: "domain invalid payload", args: outbox.PublishEvent{Stream: "METERS", EventID: id, Data: domainInvalidMsg.Data}},
		{name: "corrupt payload bytes", args: outbox.PublishEvent{Stream: "METERS", EventID: id, Data: corruptPayloadMsg.Data}},
		{name: "wrong stream", args: outbox.PublishEvent{Stream: "OTHER", EventID: id, Data: validMsg.Data}},
		{name: "wrong subject", args: outbox.PublishEvent{Stream: "METERS", EventID: id, Data: wrongSubjectMsg.Data}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sends := 0
			w := relay.Worker{
				Pool:   pool,
				Verify: verify,
				Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
					sends++
					return &js.PubAck{Stream: tc.args.Stream, Sequence: 1}, nil
				},
			}
			job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 5, Queue: outbox.Queue}, Args: tc.args}
			err := w.Work(t.Context(), job)
			stop, terminal := errors.AsType[*river.JobCancelError](err)
			if !terminal || !errors.Is(stop.Unwrap(), relay.ErrMismatch) || sends != 0 {
				t.Fatalf("got err=%v sends=%d, want terminal ErrMismatch with 0 sends", err, sends)
			}
		})
	}

	t.Run("valid publication reaches publisher with original bytes", func(t *testing.T) {
		sends := 0
		w := relay.Worker{
			Pool:   pool,
			Verify: verify,
			Publish: func(_ context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
				sends++
				if stream != "METERS" || msg.Subject != string(subject) || msg.Header.Get(js.MsgIDHeader) != id || !bytes.Equal(msg.Data, validMsg.Data) {
					t.Fatal("published altered message")
				}
				return nil, js.ErrNoStreamResponse
			},
		}
		job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 5, Queue: outbox.Queue}, Args: validArgs}
		if err := w.Work(t.Context(), job); !errors.Is(err, relay.ErrUnavailable) || sends != 1 {
			t.Fatalf("got err=%v sends=%d, want ErrUnavailable after 1 send", err, sends)
		}
	})
}

func TestBoundRoute(t *testing.T) {
	const subject event.Subject = "meters.reading.v1"
	route := outbox.Route[*wrapperspb.Int64Value]{
		Stream: "METERS",
		Contract: event.Proto(subject, func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
			return o.Entity == "meter" && o.Revision == 1 && p.GetValue() > 0
		}),
	}
	noopLookup := func(context.Context, *pgxpool.Pool, event.Identity) pgx.Row { return errRow(pgx.ErrNoRows) }
	if relay.Bound(route, nil) != nil {
		t.Fatal("accepted nil lookup")
	}
	if relay.Bound(outbox.Route[*wrapperspb.Int64Value]{Stream: "METERS"}, noopLookup) != nil {
		t.Fatal("accepted invalid route")
	}

	pool := postgrestest.ClosedPool(t)
	now := time.Now().UTC()
	id := uuid.NewV7().String()
	validMsg, err := route.Contract.Encode(id, event.Occurrence{Entity: "meter", Revision: 1, OccurredAt: now}, &wrapperspb.Int64Value{Value: 7})
	if err != nil {
		t.Fatal(err)
	}
	validArgs := outbox.PublishEvent{Stream: "METERS", EventID: id, Data: validMsg.Data}
	validPub, err := validArgs.Open(9)
	if err != nil {
		t.Fatal(err)
	}
	domainInvalidMsg, err := subject.EncodeProto(id, "meter", 1, now, &wrapperspb.Int64Value{Value: -1})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("matching proof passes verification", func(t *testing.T) {
		lookups := 0
		verify := relay.Bound(route, func(_ context.Context, db *pgxpool.Pool, got event.Identity) pgx.Row {
			lookups++
			if db != pool || got.ID != id || got.Entity != "meter" {
				t.Fatal("unexpected lookup arguments")
			}
			return refRow(validPub.Ref)
		})
		if err := verify(t.Context(), pool, validPub); err != nil || lookups != 1 {
			t.Fatalf("matching proof failed: err=%v lookups=%d", err, lookups)
		}
	})

	otherDigest := sha256.Sum256([]byte("other"))
	for _, tc := range []struct {
		name        string
		args        outbox.PublishEvent
		row         pgx.Row
		terminal    bool
		want        error
		wantLookups int
	}{
		{name: "invalid payload skips lookup", args: outbox.PublishEvent{Stream: "METERS", EventID: id, Data: domainInvalidMsg.Data}, row: refRow(validPub.Ref), terminal: true, want: relay.ErrMismatch, wantLookups: 0},
		{name: "wrong stream skips lookup", args: outbox.PublishEvent{Stream: "OTHER", EventID: id, Data: validMsg.Data}, row: refRow(validPub.Ref), terminal: true, want: relay.ErrMismatch, wantLookups: 0},
		{name: "missing proof", args: validArgs, row: errRow(pgx.ErrNoRows), terminal: true, want: relay.ErrMissing, wantLookups: 1},
		{name: "transient lookup failure", args: validArgs, row: errRow(errors.New("temporary outage")), terminal: false, want: relay.ErrRead, wantLookups: 1},
		{name: "different event id", args: validArgs, row: refRow(outbox.PublicationRef{EventID: uuid.NewV7().String(), JobID: 9, Digest: validPub.Ref.Digest}), terminal: true, want: relay.ErrMismatch, wantLookups: 1},
		{name: "different job id", args: validArgs, row: refRow(outbox.PublicationRef{EventID: id, JobID: 10, Digest: validPub.Ref.Digest}), terminal: true, want: relay.ErrMismatch, wantLookups: 1},
		{name: "different digest", args: validArgs, row: refRow(outbox.PublicationRef{EventID: id, JobID: 9, Digest: otherDigest}), terminal: true, want: relay.ErrMismatch, wantLookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lookups := 0
			sends := 0
			w := relay.Worker{
				Pool: pool,
				Verify: relay.Bound(route, func(context.Context, *pgxpool.Pool, event.Identity) pgx.Row {
					lookups++
					return tc.row
				}),
				Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
					sends++
					return &js.PubAck{Stream: tc.args.Stream, Sequence: 1}, nil
				},
			}
			job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 9, Queue: outbox.Queue}, Args: tc.args}
			err := w.Work(t.Context(), job)
			stop, terminal := errors.AsType[*river.JobCancelError](err)
			if terminal != tc.terminal {
				t.Fatalf("terminal=%t for err=%v, want %t", terminal, err, tc.terminal)
			}
			if terminal {
				err = stop.Unwrap()
			}
			if !errors.Is(err, tc.want) || sends != 0 || lookups != tc.wantLookups {
				t.Fatalf("got err=%v sends=%d lookups=%d, want %v sends=0 lookups=%d", err, sends, lookups, tc.want, tc.wantLookups)
			}
		})
	}
}

func TestSetupRegistryValidation(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	noopPublish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) { return nil, nil }
	noopVerify := func(context.Context, *pgxpool.Pool, outbox.Publication) error { return nil }

	for _, tc := range []struct {
		name  string
		setup relay.Setup
	}{
		{name: "zero workers", setup: relay.Setup{Verify: noopVerify}},
		{name: "negative workers", setup: relay.Setup{MaxWorkers: -1, Verify: noopVerify}},
		{name: "nil verifier", setup: relay.Setup{MaxWorkers: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			setup := tc.setup
			setup.CheckAccess = func(context.Context, *pgxpool.Pool) error { return nil }
			setup.Configure = func(_ *jobs.Registry, w *relay.Worker) {
				called = true
				w.Verify = noopVerify
			}
			reg := setup.Registry(pool, noopPublish)
			if called {
				t.Fatal("Configure ran on invalid Setup")
			}
			if err := jobs.Run(t.Context(), pool, reg); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("accepted invalid setup: %v", err)
			} else if err.Error() == "job_registry_invalid reason=missing_access_check" {
				t.Fatalf("misreported invalid setup: %v", err)
			}
		})
	}

	configured := false
	sentinel := errors.New("access denied")
	reg := relay.Setup{
		MaxWorkers:  1,
		Verify:      noopVerify,
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return sentinel },
		Configure: func(_ *jobs.Registry, w *relay.Worker) {
			configured = w != nil && w.Pool == pool
		},
	}.Registry(pool, noopPublish)
	if !configured {
		t.Fatal("Configure was not invoked")
	}
	if err := jobs.Run(t.Context(), pool, reg); !errors.Is(err, sentinel) {
		t.Fatalf("CheckAccess error = %v, want %v", err, sentinel)
	}
}
