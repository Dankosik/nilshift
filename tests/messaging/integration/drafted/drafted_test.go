package drafted_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/event"
)

func snapshot() *v1.OrderDrafted {
	return &v1.OrderDrafted{
		DraftId:       "018f6be9-72e8-724f-810a-6181444396ef",
		ProductId:     "c3ea8174-bda8-4d58-a270-8c8fe353628a",
		Quantity:      new(int32(2)),
		AmountMinor:   new(int64(0)),
		Currency:      "USD",
		OfferRevision: new(int64(7)),
	}
}

func TestOrderDrafted(t *testing.T) {
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 20, 12, 30, 45, 123456987, time.UTC)
	message, err := drafted.Encode(id, at, snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := drafted.Contract.Decode(message); err != nil || !proto.Equal(got, snapshot()) {
		t.Fatalf("explicit zero amount %v, error %v", got, err)
	}
	for name, mutate := range map[string]func(*v1.OrderDrafted){
		"missing draft":        func(p *v1.OrderDrafted) { p.DraftId = "" },
		"nil product":          func(p *v1.OrderDrafted) { p.ProductId = "00000000-0000-0000-0000-000000000000" },
		"product spelling":     func(p *v1.OrderDrafted) { p.ProductId = "C3EA8174-BDA8-4D58-A270-8C8FE353628A" },
		"missing quantity":     func(p *v1.OrderDrafted) { p.Quantity = nil },
		"zero quantity":        func(p *v1.OrderDrafted) { *p.Quantity = 0 },
		"negative amount":      func(p *v1.OrderDrafted) { *p.AmountMinor = -1 },
		"missing amount":       func(p *v1.OrderDrafted) { p.AmountMinor = nil },
		"unsupported currency": func(p *v1.OrderDrafted) { p.Currency = "EUR" },
		"missing revision":     func(p *v1.OrderDrafted) { p.OfferRevision = nil },
		"zero revision":        func(p *v1.OrderDrafted) { *p.OfferRevision = 0 },
	} {
		p := snapshot()
		mutate(p)
		if _, err := drafted.Encode(id, at, p); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("producer accepted %s, error %v", name, err)
		}
		o := event.Occurrence{Entity: snapshot().GetDraftId(), Revision: 1, OccurredAt: at}
		m, err := event.Subject(drafted.Subject).EncodeProto(id, o, p)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := drafted.Contract.Decode(m); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("reader accepted %s, error %v", name, err)
		}
	}
	for _, o := range []event.Occurrence{
		{Entity: snapshot().GetProductId(), Revision: 1, OccurredAt: at},
		{Entity: snapshot().GetDraftId(), Revision: 0, OccurredAt: at},
		{Entity: snapshot().GetDraftId(), Revision: 2, OccurredAt: at},
		{Entity: snapshot().GetDraftId(), Revision: 1, OccurredAt: at, CausationID: "019ff8c0-725f-7c88-9a0f-1e886dd9ea31"},
	} {
		m, err := event.Subject(drafted.Subject).EncodeProto(id, o, snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := drafted.Contract.Decode(m); !errors.Is(err, event.ErrInvalid) {
			t.Fatal(o, err)
		}
	}
}
