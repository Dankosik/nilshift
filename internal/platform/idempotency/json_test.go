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
	for _, status := range []int{200, 299} {
		f := idempotency.JSON[string, string]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: status}
		if err := f.Validate(); err != nil {
			t.Errorf("rejected valid 2xx status %d: %v", status, err)
		}
	}
	for _, f := range []idempotency.JSON[string, string]{
		{ComparisonVersion: 1, HTTPStatus: 201},
		{ResponseVersion: 1, HTTPStatus: 201},
		{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 199},
		{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 300},
	} {
		if _, err := f.Encode("intent", "accepted"); err == nil {
			t.Errorf("accepted invalid format %+v", f)
		}
		matching := idempotency.Receipt{
			ComparisonVersion: f.ComparisonVersion,
			Intent:            []byte(`"intent"`),
			ResponseVersion:   f.ResponseVersion,
			HTTPStatus:        f.HTTPStatus,
			Response:          []byte(`"accepted"`),
		}
		if got, err := f.DecodeResponse(matching); !errors.Is(err, idempotency.ErrUnresolved) || got != "" {
			t.Errorf("DecodeResponse accepted invalid format %+v: (%q, %v)", f, got, err)
		}
		if got, err := f.DecodeIntent(matching); !errors.Is(err, idempotency.ErrUnresolved) || got != "" {
			t.Errorf("DecodeIntent accepted invalid format %+v: (%q, %v)", f, got, err)
		}
	}
	nullable := idempotency.JSON[*string, *string]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 201}
	value := "ok"
	if _, err := nullable.Encode(nil, &value); err == nil {
		t.Error("Encode accepted JSON null intent")
	}
	if _, err := nullable.Encode(&value, nil); err == nil {
		t.Error("Encode accepted JSON null response")
	}
	unmarshalable := idempotency.JSON[any, any]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 201}
	if _, err := unmarshalable.Encode(func() {}, "ok"); err == nil {
		t.Error("Encode accepted unmarshalable intent")
	}
	if _, err := unmarshalable.Encode("ok", func() {}); err == nil {
		t.Error("Encode accepted unmarshalable response")
	}
}

func TestJSONReplay(t *testing.T) {
	type intent struct {
		Action string `json:"action"`
	}
	type response struct {
		ID int `json:"id"`
	}
	format := idempotency.JSON[intent, response]{ComparisonVersion: 2, ResponseVersion: 3, HTTPStatus: 201}
	saved, err := format.Encode(intent{Action: "ship"}, response{ID: 7})
	if err != nil {
		t.Fatal(err)
	}
	errDenied := errors.New("access denied")
	same := func(want intent) func(intent) bool {
		return func(got intent) bool { return got == want }
	}
	authorizeMatch := func(authoritative intent) func(response) (func(intent) bool, error) {
		return func(got response) (func(intent) bool, error) {
			if got.ID != 7 {
				t.Errorf("authorize saw response %+v, want ID=7", got)
			}
			return same(authoritative), nil
		}
	}

	t.Run("positive_control", func(t *testing.T) {
		var order []string
		got, err := format.Replay(saved,
			func(resp response) (func(intent) bool, error) {
				order = append(order, "authorize")
				if resp.ID != 7 {
					t.Fatalf("authorize saw %+v", resp)
				}
				return func(savedIntent intent) bool {
					order = append(order, "authoritative")
					return savedIntent == (intent{Action: "ship"})
				}, nil
			},
			func(savedIntent intent) bool {
				order = append(order, "incoming")
				return savedIntent == (intent{Action: "ship"})
			},
		)
		if err != nil || got != (response{ID: 7}) {
			t.Fatalf("Replay = (%+v, %v), want ({ID:7}, nil)", got, err)
		}
		wantOrder := []string{"authorize", "authoritative", "incoming"}
		if len(order) != len(wantOrder) || order[0] != wantOrder[0] || order[1] != wantOrder[1] || order[2] != wantOrder[2] {
			t.Fatalf("order = %v, want %v", order, wantOrder)
		}
	})

	t.Run("unauthorized_precedes_mismatch_and_intent_decode", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			receipt idempotency.Receipt
		}{
			{"different_incoming_intent", saved},
			{"wrong_comparison_version", func() idempotency.Receipt { r := saved; r.ComparisonVersion++; return r }()},
			{"corrupt_saved_intent", func() idempotency.Receipt { r := saved; r.Intent = []byte(`{"action":"ship","extra":1}`); return r }()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := format.Replay(tc.receipt,
					func(response) (func(intent) bool, error) {
						return nil, errDenied
					},
					func(intent) bool {
						t.Fatal("matchIncoming ran after authorize denied replay")
						return false
					},
				)
				if !errors.Is(err, errDenied) || errors.Is(err, idempotency.ErrMismatch) || errors.Is(err, idempotency.ErrUnresolved) || got != (response{}) {
					t.Fatalf("Replay = (%+v, %v), want %v", got, err, errDenied)
				}
			})
		}
	})

	t.Run("corrupt_response_fails_before_authorize", func(t *testing.T) {
		bad := saved
		bad.Response = []byte(`{"id":7,"extra":1}`)
		got, err := format.Replay(bad,
			func(response) (func(intent) bool, error) {
				t.Fatal("authorize ran on corrupt response")
				return nil, nil
			},
			func(intent) bool {
				t.Fatal("matchIncoming ran on corrupt response")
				return true
			},
		)
		if !errors.Is(err, idempotency.ErrUnresolved) || got != (response{}) {
			t.Fatalf("Replay(bad response) = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("nil_callbacks_fail_closed", func(t *testing.T) {
		if got, err := format.Replay(saved, nil, same(intent{Action: "ship"})); !errors.Is(err, idempotency.ErrUnresolved) || got != (response{}) {
			t.Fatalf("nil authorize = (%+v, %v), want ErrUnresolved", got, err)
		}
		if got, err := format.Replay(saved, func(response) (func(intent) bool, error) {
			t.Fatal("authorize ran with nil matchIncoming")
			return same(intent{Action: "ship"}), nil
		}, nil); !errors.Is(err, idempotency.ErrUnresolved) || got != (response{}) {
			t.Fatalf("nil matchIncoming = (%+v, %v), want ErrUnresolved", got, err)
		}
		if got, err := format.Replay(saved, func(response) (func(intent) bool, error) {
			return nil, nil
		}, func(intent) bool {
			t.Fatal("matchIncoming ran with nil authoritative matcher")
			return true
		}); !errors.Is(err, idempotency.ErrUnresolved) || got != (response{}) {
			t.Fatalf("nil authoritative matcher = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("corrupt_intent_fails_before_matchers", func(t *testing.T) {
		bad := saved
		bad.Intent = []byte(`null`)
		got, err := format.Replay(bad,
			func(response) (func(intent) bool, error) {
				return func(intent) bool {
					t.Fatal("authoritative matcher ran on corrupt intent")
					return true
				}, nil
			},
			func(intent) bool {
				t.Fatal("matchIncoming ran on corrupt intent")
				return true
			},
		)
		if !errors.Is(err, idempotency.ErrUnresolved) || got != (response{}) {
			t.Fatalf("Replay(bad intent) = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("authoritative_mismatch_precedes_incoming_mismatch", func(t *testing.T) {
		got, err := format.Replay(saved,
			authorizeMatch(intent{Action: "cancel"}),
			func(intent) bool {
				t.Fatal("matchIncoming ran after authoritative mismatch")
				return false
			},
		)
		if !errors.Is(err, idempotency.ErrUnresolved) || errors.Is(err, idempotency.ErrMismatch) || got != (response{}) {
			t.Fatalf("Replay(authoritative drift) = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("incoming_mismatch", func(t *testing.T) {
		got, err := format.Replay(saved,
			authorizeMatch(intent{Action: "ship"}),
			same(intent{Action: "cancel"}),
		)
		if !errors.Is(err, idempotency.ErrMismatch) || got != (response{}) {
			t.Fatalf("Replay(incoming mismatch) = (%+v, %v), want ErrMismatch", got, err)
		}
	})
}
