package exportjob

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error { return r.scan(dest...) }

type stubQuerier struct {
	row pgx.Row
}

func (q stubQuerier) QueryRow(context.Context, string, ...any) pgx.Row { return q.row }

func TestSubmissionReplayOrderingAndInvariants(t *testing.T) {
	type sampleFilter struct {
		Warehouse string `json:"warehouse"`
	}
	const (
		runID     = "019a0000-0000-7000-8000-000000000010"
		tenantID  = "019a0000-0000-7000-8000-000000000001"
		userID    = "019a0000-0000-7000-8000-000000000002"
		key       = "019a0000-0000-7000-8000-000000000003"
		operation = "shipping.statement"
	)
	profile := Profile[sampleFilter]{
		Queue: "statements", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
		Validate: func(f sampleFilter) bool { return f.Warehouse != "" },
	}
	format := idempotency.JSON[sampleFilter, acceptance]{
		ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: AcceptedStatus,
	}
	binding := requestBinding{Operation: operation, Key: key}
	storedRaw, err := profile.encode(sampleFilter{Warehouse: "north"}, &binding)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := format.Encode(sampleFilter{Warehouse: "north"}, acceptance{ID: runID})
	if err != nil {
		t.Fatal(err)
	}
	storedQuerier := func(raw []byte) idempotency.RowQuerier {
		return stubQuerier{row: stubRow{scan: func(dest ...any) error {
			version, ok := dest[0].(*int64)
			if !ok {
				return errors.New("unexpected version destination")
			}
			payload, ok := dest[1].(*[]byte)
			if !ok {
				return errors.New("unexpected payload destination")
			}
			*version = 1
			*payload = raw
			return nil
		}}}
	}
	makeSub := func(incoming sampleFilter, auth func(context.Context, idempotency.RowQuerier, Actor, sampleFilter) error) submission[sampleFilter] {
		return submission[sampleFilter]{
			command: &Command[sampleFilter]{
				Profile:         profile,
				Operation:       operation,
				Equal:           command.EqualValues[sampleFilter],
				AuthorizeReplay: auth,
			},
			format:  format,
			actor:   Actor{TenantID: tenantID, UserID: userID},
			filter:  incoming,
			binding: binding,
		}
	}

	t.Run("positive_control", func(t *testing.T) {
		sub := makeSub(sampleFilter{Warehouse: "north"}, func(_ context.Context, _ idempotency.RowQuerier, _ Actor, got sampleFilter) error {
			if got.Warehouse != "north" {
				t.Fatalf("AuthorizeReplay saw %+v", got)
			}
			return nil
		})
		got, err := sub.replay(t.Context(), storedQuerier(storedRaw), saved)
		if err != nil || got != (acceptance{ID: runID}) {
			t.Fatalf("replay = (%+v, %v), want %q", got, err, runID)
		}
	})

	t.Run("unauthorized_precedes_incoming_mismatch", func(t *testing.T) {
		errDenied := errors.New("export_denied")
		sub := makeSub(sampleFilter{Warehouse: "south"}, func(context.Context, idempotency.RowQuerier, Actor, sampleFilter) error {
			return errDenied
		})
		got, err := sub.replay(t.Context(), storedQuerier(storedRaw), saved)
		if !errors.Is(err, errDenied) || errors.Is(err, idempotency.ErrMismatch) || got != (acceptance{}) {
			t.Fatalf("replay = (%+v, %v), want %v", got, err, errDenied)
		}
	})

	t.Run("missing_or_mismatched_request_binding_returns_unresolved", func(t *testing.T) {
		unboundRaw, err := profile.encode(sampleFilter{Warehouse: "north"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		wrongKey := requestBinding{Operation: operation, Key: "019a0000-0000-7000-8000-000000000099"}
		wrongRaw, err := profile.encode(sampleFilter{Warehouse: "north"}, &wrongKey)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			raw  []byte
		}{
			{"nil_binding", unboundRaw},
			{"different_key", wrongRaw},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sub := makeSub(sampleFilter{Warehouse: "north"}, func(context.Context, idempotency.RowQuerier, Actor, sampleFilter) error {
					t.Fatal("AuthorizeReplay ran with invalid request binding")
					return nil
				})
				got, err := sub.replay(t.Context(), storedQuerier(tc.raw), saved)
				if !errors.Is(err, idempotency.ErrUnresolved) || got != (acceptance{}) {
					t.Fatalf("replay = (%+v, %v), want ErrUnresolved", got, err)
				}
			})
		}
	})

	t.Run("invalid_saved_intent_returns_unresolved", func(t *testing.T) {
		invalidSaved, err := format.Encode(sampleFilter{Warehouse: ""}, acceptance{ID: runID})
		if err != nil {
			t.Fatal(err)
		}
		sub := makeSub(sampleFilter{Warehouse: "north"}, func(context.Context, idempotency.RowQuerier, Actor, sampleFilter) error {
			return nil
		})
		sub.command.Equal = func(sampleFilter, sampleFilter) bool { return true }
		got, err := sub.replay(t.Context(), storedQuerier(storedRaw), invalidSaved)
		if !errors.Is(err, idempotency.ErrUnresolved) || got != (acceptance{}) {
			t.Fatalf("replay(invalid saved intent) = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("authoritative_filter_drift_returns_unresolved", func(t *testing.T) {
		driftedSaved, err := format.Encode(sampleFilter{Warehouse: "west"}, acceptance{ID: runID})
		if err != nil {
			t.Fatal(err)
		}
		sub := makeSub(sampleFilter{Warehouse: "west"}, func(context.Context, idempotency.RowQuerier, Actor, sampleFilter) error {
			return nil
		})
		got, err := sub.replay(t.Context(), storedQuerier(storedRaw), driftedSaved)
		if !errors.Is(err, idempotency.ErrUnresolved) || got != (acceptance{}) {
			t.Fatalf("replay(authoritative drift) = (%+v, %v), want ErrUnresolved", got, err)
		}
	})

	t.Run("incoming_mismatch", func(t *testing.T) {
		sub := makeSub(sampleFilter{Warehouse: "south"}, func(context.Context, idempotency.RowQuerier, Actor, sampleFilter) error {
			return nil
		})
		got, err := sub.replay(t.Context(), storedQuerier(storedRaw), saved)
		if !errors.Is(err, idempotency.ErrMismatch) || got != (acceptance{}) {
			t.Fatalf("replay(different filter) = (%+v, %v), want ErrMismatch", got, err)
		}
	})
}

type failingMarshalFilter struct{}

func (failingMarshalFilter) MarshalJSON() ([]byte, error) {
	return nil, errors.New("marshal failed")
}

func TestProfileEncodeBounds(t *testing.T) {
	type sampleFilter struct {
		Warehouse string `json:"warehouse"`
	}
	profile := Profile[sampleFilter]{
		Queue: "statements", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
		Validate: func(f sampleFilter) bool { return f.Warehouse != "" },
	}
	empty, err := profile.encode(sampleFilter{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	fit := sampleFilter{Warehouse: strings.Repeat("a", maxInputBytes-len(empty))}
	raw, err := profile.encode(fit, nil)
	if err != nil || len(raw) != maxInputBytes {
		t.Fatalf("encode(exact limit) = (len=%d, %v), want len=%d", len(raw), err, maxInputBytes)
	}
	tooBig := sampleFilter{Warehouse: fit.Warehouse + "a"}
	if raw, err := profile.encode(tooBig, nil); raw != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("encode(oversized) = (%d bytes, %v), want %v", len(raw), err, postgres.ErrTarget)
	}

	broken := Profile[failingMarshalFilter]{
		Queue: "statements", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
		Validate: func(failingMarshalFilter) bool { return true },
	}
	if raw, err := broken.encode(failingMarshalFilter{}, nil); raw != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("encode(marshal error) = (%d bytes, %v), want %v", len(raw), err, postgres.ErrTarget)
	}
}
