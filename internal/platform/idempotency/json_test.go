package idempotency_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/idempotency"
)

func TestJSONReceipt(t *testing.T) {
	type saved struct {
		ID int `json:"id"`
	}
	format := idempotency.JSON[string, saved]{ComparisonVersion: 2, ResponseVersion: 3, HTTPStatus: 201}
	old := idempotency.Receipt{ComparisonVersion: 2, Intent: []byte(`"request"`), ResponseVersion: 3, HTTPStatus: 201, Response: []byte(`{"id":7}`)}
	if got, err := format.Encode("request", saved{ID: 7}); err != nil || got.ComparisonVersion != 2 || got.ResponseVersion != 3 || got.HTTPStatus != 201 || string(got.Intent) != string(old.Intent) || string(got.Response) != string(old.Response) {
		t.Fatalf("encode = %+v, %v", got, err)
	}
	if got, err := format.DecodeResponse(old); err != nil || got.ID != 7 {
		t.Fatalf("decode = %+v, %v", got, err)
	}
	if got, err := format.DecodeIntent(old); err != nil || got != "request" {
		t.Fatalf("intent = %q, %v", got, err)
	}
	for _, bad := range []string{`{"id":1,"id":2}`, `{"id":7,"extra":1}`, `{"id":7`, `null`, `{"id":7}{}`} {
		r := old
		r.Response = []byte(bad)
		if got, err := format.DecodeResponse(r); !errors.Is(err, idempotency.ErrUnresolved) || got.ID != 0 {
			t.Errorf("bad response %s = %+v, %v", bad, got, err)
		}
	}
	r := old
	r.ComparisonVersion++
	if got, err := format.DecodeResponse(r); err != nil || got.ID != 7 {
		t.Fatalf("cannot authorize before intent decoding: %+v, %v", got, err)
	}
	if got, err := format.DecodeIntent(r); !errors.Is(err, idempotency.ErrUnresolved) || got != "" {
		t.Errorf("bad comparison = %q, %v", got, err)
	}
	for _, field := range []*int{&old.ResponseVersion, &old.HTTPStatus} {
		*field++
		if got, err := format.DecodeResponse(old); !errors.Is(err, idempotency.ErrUnresolved) || got.ID != 0 {
			t.Errorf("bad metadata = %+v, %v", got, err)
		}
		*field--
	}
}

func TestInvalidReceiptFormat(t *testing.T) {
	for _, f := range []idempotency.JSON[string, string]{
		{ComparisonVersion: 1, HTTPStatus: 201},
		{ResponseVersion: 1, HTTPStatus: 201},
		{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 199},
		{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 300},
	} {
		if _, err := f.Encode("intent", "accepted"); err == nil {
			t.Errorf("accepted invalid format %+v", f)
		}
	}
}
