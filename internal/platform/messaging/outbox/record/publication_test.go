package outbox_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/record"
)

type stubTx struct{ pgx.Tx }

func TestPublication(t *testing.T) {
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
		t.Fatal(pub, err)
	}
	pub.Payload[0] = 'x'
	if !bytes.Equal(job.Data, original) {
		t.Fatal("verification mutated publication")
	}
	if _, err := job.Open(0); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("publication without a job ID returned %v", err)
	}
	for _, bad := range []outbox.PublishEvent{
		{Stream: "OTHER.*", EventID: id, Data: m.Data},
		{Stream: "ORDERS", EventID: id, Data: []byte{255}},
		{Stream: "ORDERS", EventID: "019ff8c0-725f-7c88-9a0f-1e886dd9ea31", Data: m.Data},
	} {
		if _, err := bad.Open(42); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestRouteValidation(t *testing.T) {
	contract := event.Proto("orders.drafted.v1", func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
		return o.Entity != "" && p.GetValue() > 0
	})
	route := outbox.Route[*wrapperspb.Int64Value]{Stream: "ORDERS", Contract: contract}
	if !route.Valid() {
		t.Fatal("rejected valid route")
	}
	if !outbox.ValidStream(strings.Repeat("a", 255)) || outbox.ValidStream(strings.Repeat("é", 128)) {
		t.Fatal("stream name limit must be 255 bytes")
	}
	if outbox.ValidStream("order\u00a0events") || outbox.ValidStream("") {
		t.Fatal("accepted whitespace or an empty stream name")
	}
	if (outbox.Route[*wrapperspb.Int64Value]{Stream: "bad.stream", Contract: contract}).Valid() {
		t.Fatal("accepted invalid stream")
	}
	if (outbox.Route[*wrapperspb.Int64Value]{Stream: "ORDERS"}).Valid() {
		t.Fatal("accepted zero contract")
	}
	o := event.Occurrence{Entity: "draft-1", Revision: 1, OccurredAt: time.Now().UTC()}
	if _, err := route.RecordTx(t.Context(), nil, nil, o, &wrapperspb.Int64Value{Value: 0}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("invalid payload returned %v", err)
	}
	if _, err := route.RecordTx(t.Context(), nil, nil, o, &wrapperspb.Int64Value{Value: 1}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("missing transaction returned %v", err)
	}
	badStream := outbox.Route[*wrapperspb.Int64Value]{Stream: "bad.stream", Contract: contract}
	if _, err := badStream.RecordTx(t.Context(), stubTx{}, new(river.Client[pgx.Tx]), o, &wrapperspb.Int64Value{Value: 1}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("invalid stream returned %v", err)
	}
}
