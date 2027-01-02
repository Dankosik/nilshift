package outbox_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox"
)

type stubTx struct{ pgx.Tx }

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

func TestPublication(t *testing.T) {
	t.Parallel()
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	o := event.Occurrence{Entity: "draft", Revision: 1, OccurredAt: time.Now()}
	m, err := event.Subject("orders.drafted.v1").Encode(id, o, []byte("original"))
	if err != nil {
		t.Fatal(err)
	}
	job := outbox.PublishEvent{Stream: "ORDERS", EventID: id, Data: m.Data}
	original := bytes.Clone(m.Data)

	pub, err := job.Open(42)
	want := outbox.PublicationRef{EventID: id, JobID: 42, Digest: sha256.Sum256(original)}
	if err != nil || pub.ID != id || pub.Subject != m.Subject || pub.Ref != want || string(pub.Payload) != "original" {
		t.Fatalf("Open = (%+v, %v)", pub, err)
	}
	pub.Payload[0] = 'x'
	if !bytes.Equal(job.Data, original) {
		t.Fatal("mutating opened payload mutated job bytes")
	}

	for _, tc := range []struct {
		name  string
		jobID int64
		job   outbox.PublishEvent
	}{
		{name: "zero_job_id", jobID: 0, job: job},
		{name: "negative_job_id", jobID: -1, job: job},
		{name: "invalid_stream", jobID: 42, job: outbox.PublishEvent{Stream: "OTHER.*", EventID: id, Data: m.Data}},
		{name: "corrupt_envelope", jobID: 42, job: outbox.PublishEvent{Stream: "ORDERS", EventID: id, Data: []byte{255}}},
		{name: "mismatched_event_id", jobID: 42, job: outbox.PublishEvent{Stream: "ORDERS", EventID: "019ff8c0-725f-7c88-9a0f-1e886dd9ea31", Data: m.Data}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := tc.job.Open(tc.jobID); !errors.Is(err, outbox.ErrInvalid) {
				t.Fatalf("Open(%s) = %v, want outbox.ErrInvalid", tc.name, err)
			}
		})
	}
}

func TestValidStream(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		stream string
		want   bool
	}{
		{name: "simple", stream: "ORDERS", want: true},
		{name: "max_255_bytes", stream: strings.Repeat("a", 255), want: true},
		{name: "256_bytes_utf8", stream: strings.Repeat("é", 128), want: false},
		{name: "empty", stream: "", want: false},
		{name: "dot", stream: "bad.stream", want: false},
		{name: "wildcard_star", stream: "ORDERS*", want: false},
		{name: "wildcard_gt", stream: "ORDERS>", want: false},
		{name: "slash", stream: "ORDERS/A", want: false},
		{name: "backslash", stream: `ORDERS\A`, want: false},
		{name: "nbsp", stream: "order\u00a0events", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := outbox.ValidStream(tc.stream); got != tc.want {
				t.Fatalf("ValidStream(%q) = %t, want %t", tc.stream, got, tc.want)
			}
		})
	}
}

func TestRecordTxAndRouteValidation(t *testing.T) {
	t.Parallel()
	contract := event.Proto("orders.drafted.v1", func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
		return o.Entity != "" && p.GetValue() > 0
	})
	route := outbox.Route[*wrapperspb.Int64Value]{Stream: "ORDERS", Contract: contract}
	if !route.Valid() {
		t.Fatal("rejected valid route")
	}
	if (outbox.Route[*wrapperspb.Int64Value]{Stream: "bad.stream", Contract: contract}).Valid() {
		t.Fatal("accepted invalid stream")
	}
	if (outbox.Route[*wrapperspb.Int64Value]{Stream: "ORDERS"}).Valid() {
		t.Fatal("accepted zero contract")
	}

	o := event.Occurrence{Entity: "draft-1", Revision: 1, OccurredAt: time.Now().UTC()}
	validMsg, err := contract.Encode(uuid.NewV7().String(), o, &wrapperspb.Int64Value{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	client := new(river.Client[pgx.Tx])

	for _, tc := range []struct {
		name   string
		tx     pgx.Tx
		client *river.Client[pgx.Tx]
		stream string
		msg    event.Message
	}{
		{name: "nil_tx", tx: nil, client: client, stream: "ORDERS", msg: validMsg},
		{name: "nil_client", tx: stubTx{}, client: nil, stream: "ORDERS", msg: validMsg},
		{name: "invalid_stream", tx: stubTx{}, client: client, stream: "bad.stream", msg: validMsg},
		{name: "corrupt_message", tx: stubTx{}, client: client, stream: "ORDERS", msg: event.Message{Subject: "orders.drafted.v1", Data: []byte{255}}},
		{name: "subject_mismatch", tx: stubTx{}, client: client, stream: "ORDERS", msg: event.Message{Subject: "orders.other.v1", Data: validMsg.Data}},
	} {
		t.Run("record_tx_"+tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := outbox.RecordTx(t.Context(), tc.tx, tc.client, tc.stream, tc.msg); !errors.Is(err, outbox.ErrInvalid) {
				t.Fatalf("RecordTx(%s) = %v, want outbox.ErrInvalid", tc.name, err)
			}
		})
	}

	if _, err := route.RecordTx(t.Context(), nil, nil, o, &wrapperspb.Int64Value{Value: 0}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("invalid payload returned %v, want event.ErrInvalid", err)
	}
	if _, err := route.RecordTx(t.Context(), nil, nil, o, &wrapperspb.Int64Value{Value: 1}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("missing transaction returned %v, want outbox.ErrInvalid", err)
	}
	badStream := outbox.Route[*wrapperspb.Int64Value]{
		Stream: "bad.stream",
		Contract: event.Proto("orders.drafted.v1", func(event.Occurrence, *wrapperspb.Int64Value) bool {
			t.Error("validator ran on invalid stream")
			return false
		}),
	}
	if _, err := badStream.RecordTx(t.Context(), stubTx{}, client, o, &wrapperspb.Int64Value{Value: 0}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("invalid stream returned %v, want outbox.ErrInvalid", err)
	}
}

func TestReadRef(t *testing.T) {
	t.Parallel()
	validID := uuid.NewV7().String()
	validDigest := sha256.Sum256([]byte("envelope"))
	scanErr := errors.New("scan failed")

	rowOf := func(eventID string, jobID int64, digest []byte) pgx.Row {
		return stubRow{scan: func(dest ...any) error {
			eventIDDest, ok0 := dest[0].(*string)
			jobIDDest, ok1 := dest[1].(*int64)
			digestDest, ok2 := dest[2].(*[]byte)
			if len(dest) != 3 || !ok0 || !ok1 || !ok2 {
				return errors.New("unexpected scan target")
			}
			*eventIDDest = eventID
			*jobIDDest = jobID
			*digestDest = digest
			return nil
		}}
	}

	got, err := outbox.ReadRef(rowOf(validID, 7, validDigest[:]))
	want := outbox.PublicationRef{EventID: validID, JobID: 7, Digest: validDigest}
	if err != nil || got != want {
		t.Fatalf("ReadRef(valid) = (%+v, %v), want (%+v, nil)", got, err, want)
	}

	for _, tc := range []struct {
		name string
		row  pgx.Row
		want error
	}{
		{name: "nil_row", row: nil, want: outbox.ErrInvalid},
		{name: "scan_error", row: stubRow{scan: func(...any) error { return scanErr }}, want: scanErr},
		{name: "no_rows", row: stubRow{scan: func(...any) error { return pgx.ErrNoRows }}, want: pgx.ErrNoRows},
		{name: "short_digest", row: rowOf(validID, 7, validDigest[:sha256.Size-1]), want: outbox.ErrInvalid},
		{name: "long_digest", row: rowOf(validID, 7, append(validDigest[:], 0)), want: outbox.ErrInvalid},
		{name: "zero_job_id", row: rowOf(validID, 0, validDigest[:]), want: outbox.ErrInvalid},
		{name: "negative_job_id", row: rowOf(validID, -5, validDigest[:]), want: outbox.ErrInvalid},
		{name: "non_v7_event_id", row: rowOf(uuid.New().String(), 7, validDigest[:]), want: outbox.ErrInvalid},
		{name: "empty_event_id", row: rowOf("", 7, validDigest[:]), want: outbox.ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := outbox.ReadRef(tc.row); !errors.Is(err, tc.want) {
				t.Fatalf("ReadRef(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}
