package relay_test

import (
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
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/internal/platform/messaging/outbox/relay"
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
		eventID, ok0 := dest[0].(*string)
		jobID, ok1 := dest[1].(*int64)
		digest, ok2 := dest[2].(*[]byte)
		if len(dest) != 3 || !ok0 || !ok1 || !ok2 {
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

func TestContractOnlyAndBoundRoute(t *testing.T) {
	const subject event.Subject = "meters.reading.v1"
	route := outbox.Route[*wrapperspb.Int64Value]{
		Stream: "METERS",
		Contract: event.Proto(subject, func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
			return o.Entity == "meter" && o.Revision == 1 && p.GetValue() > 0
		}),
	}
	noopLookup := func(context.Context, *pgxpool.Pool, event.Identity) pgx.Row { return errRow(pgx.ErrNoRows) }
	if relay.ContractOnly(outbox.Route[*wrapperspb.Int64Value]{Stream: "bad.stream", Contract: route.Contract}) != nil ||
		relay.ContractOnly(outbox.Route[*wrapperspb.Int64Value]{Stream: "METERS"}) != nil ||
		relay.Bound(route, nil) != nil ||
		relay.Bound(outbox.Route[*wrapperspb.Int64Value]{Stream: "METERS"}, noopLookup) != nil {
		t.Fatal("accepted invalid route or nil lookup")
	}

	verify := relay.ContractOnly(route)
	if verify == nil {
		t.Fatal("rejected valid route")
	}
	pool := postgrestest.ClosedPool(t)
	o := event.Occurrence{Entity: "meter", Revision: 1, OccurredAt: time.Now().UTC()}
	id := uuid.NewV7().String()

	openPub := func(stream string, msg event.Message) outbox.Publication {
		t.Helper()
		pub, err := (outbox.PublishEvent{Stream: stream, EventID: id, Data: msg.Data}).Open(9)
		if err != nil {
			t.Fatal(err)
		}
		return pub
	}
	validMsg, err := route.Contract.Encode(id, o, &wrapperspb.Int64Value{Value: 7})
	if err != nil {
		t.Fatal(err)
	}
	domainInvalidMsg, err := subject.EncodeProto(id, o, &wrapperspb.Int64Value{Value: -1})
	if err != nil {
		t.Fatal(err)
	}
	corruptPayloadMsg, err := subject.Encode(id, o, []byte{255})
	if err != nil {
		t.Fatal(err)
	}
	wrongSubjectMsg, err := event.Subject("meters.other.v1").EncodeProto(id, o, &wrapperspb.Int64Value{Value: 7})
	if err != nil {
		t.Fatal(err)
	}

	validPub := openPub("METERS", validMsg)
	if err := verify(t.Context(), pool, validPub); err != nil {
		t.Fatalf("ContractOnly rejected valid publication: %v", err)
	}
	copyJob, err := (outbox.PublishEvent{Stream: "METERS", EventID: id, Data: validMsg.Data}).Open(10)
	if err != nil {
		t.Fatal(err)
	}
	if err := verify(t.Context(), pool, copyJob); err != nil {
		t.Fatalf("ContractOnly rejected the same event in another job: %v", err)
	}
	for _, tc := range []struct {
		name string
		pub  outbox.Publication
	}{
		{"domain_invalid", openPub("METERS", domainInvalidMsg)},
		{"corrupt_payload", openPub("METERS", corruptPayloadMsg)},
		{"wrong_stream", openPub("OTHER", validMsg)},
		{"wrong_subject", openPub("METERS", wrongSubjectMsg)},
	} {
		if err := verify(t.Context(), pool, tc.pub); !errors.Is(err, outbox.ErrInvalid) {
			t.Errorf("ContractOnly(%s) = %v, want outbox.ErrInvalid", tc.name, err)
		}
	}

	lookups := 0
	boundOK := relay.Bound(route, func(_ context.Context, db *pgxpool.Pool, got event.Identity) pgx.Row {
		lookups++
		if db != pool || got.ID != id || got.Entity != "meter" {
			t.Fatal("unexpected lookup arguments")
		}
		return refRow(validPub.Ref)
	})
	if err := boundOK(t.Context(), pool, validPub); err != nil || lookups != 1 {
		t.Fatalf("Bound matching proof = %v (lookups=%d)", err, lookups)
	}

	transientErr := errors.New("temporary outage")
	otherDigest := sha256.Sum256([]byte("other"))
	for _, tc := range []struct {
		name        string
		pub         outbox.Publication
		row         pgx.Row
		want        error
		wantLookups int
	}{
		{"invalid_payload_skips_lookup", openPub("METERS", domainInvalidMsg), refRow(validPub.Ref), outbox.ErrInvalid, 0},
		{"wrong_stream_skips_lookup", openPub("OTHER", validMsg), refRow(validPub.Ref), outbox.ErrInvalid, 0},
		{"missing_proof", validPub, errRow(pgx.ErrNoRows), pgx.ErrNoRows, 1},
		{"transient_lookup_failure", validPub, errRow(transientErr), transientErr, 1},
		{"different_event_id", validPub, refRow(outbox.PublicationRef{EventID: uuid.NewV7().String(), JobID: 9, Digest: validPub.Ref.Digest}), outbox.ErrInvalid, 1},
		{"different_job_id", copyJob, refRow(validPub.Ref), outbox.ErrInvalid, 1},
		{"different_digest", validPub, refRow(outbox.PublicationRef{EventID: id, JobID: 9, Digest: otherDigest}), outbox.ErrInvalid, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := 0
			bound := relay.Bound(route, func(context.Context, *pgxpool.Pool, event.Identity) pgx.Row {
				called++
				return tc.row
			})
			if err := bound(t.Context(), pool, tc.pub); !errors.Is(err, tc.want) || called != tc.wantLookups {
				t.Fatalf("Bound = %v (lookups=%d), want %v (lookups=%d)", err, called, tc.want, tc.wantLookups)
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
		{name: "zero_workers", setup: relay.Setup{Verify: noopVerify}},
		{name: "negative_workers", setup: relay.Setup{MaxWorkers: -1, Verify: noopVerify}},
		{name: "nil_verifier", setup: relay.Setup{MaxWorkers: 1}},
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
			if err := reg.Validate(); !errors.Is(err, jobs.ErrRegistry) || err.Error() == "job_registry_invalid reason=missing_access_check" {
				t.Fatalf("invalid setup Validate = %v, want ErrRegistry", err)
			}
		})
	}

	configured := false
	reg := relay.Setup{
		MaxWorkers: 1,
		Verify:     noopVerify,
		Configure: func(_ *jobs.Registry, w *relay.Worker) {
			configured = w != nil && w.Pool == pool
		},
	}.Registry(pool, noopPublish)
	if !configured || reg.Validate() != nil {
		t.Fatalf("valid Setup failed: configured=%t err=%v", configured, reg.Validate())
	}

	fix := postgrestest.WriteFixture(t, "relay-secret\n")
	cmd := relay.Setup{
		Owner: "orders", ServiceName: "orders-relay", MaxWorkers: 1, Verify: noopVerify,
		Configure: func(r *jobs.Registry, _ *relay.Worker) {
			r.Connect = func(context.Context) error { return nil }
		},
	}.Command("")
	cfg := relay.Config{
		Postgres: fix.Config("orders", "orders_worker"),
	}
	if err := cmd.Run(t.Context(), cfg); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("Command with Configure setting r.Connect = %v, want ErrRegistry", err)
	}
}
