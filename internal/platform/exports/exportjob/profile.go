package exportjob

import (
	"encoding/json/v2"
	"math"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// StatePending indicates the export run has been accepted and awaits generation.
	StatePending = "pending"
	// StateSucceeded indicates the export run finished and published result bytes.
	StateSucceeded = "succeeded"
	// StateFailed indicates the export run terminated with a FailureCode.
	StateFailed = "failed"
)

const (
	// FailureAttemptsExhausted records that River discarded the generation job after exhausting max_attempts.
	FailureAttemptsExhausted = "attempts_exhausted"
	// FailureExecutionLost records that the generation job is missing, mismatched, cancelled, or completed without publishing.
	FailureExecutionLost = "execution_lost"
	// FailureResultTooLarge records that generated snapshot bytes exceeded Profile.MaxResultBytes.
	FailureResultTooLarge = "result_too_large"
	// FailureAccessRevoked records that the export owner lost permission during generation or publication.
	FailureAccessRevoked = "access_revoked"
)

const (
	maxInputBytes      = 16 << 10
	maxResultBytes     = 1 << 20
	maxResultTTLMicros = math.MaxInt64 / int64(time.Microsecond)
)

// Actor identifies the owning tenant and user UUIDs for an export run.
type Actor struct {
	// TenantID is the canonical UUID of the owning tenant.
	TenantID string
	// UserID is the canonical UUID of the owning user within the tenant.
	UserID string
}

// Valid reports whether both TenantID and UserID are valid UUIDs.
func (a Actor) Valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.UserID)
}

func validRunKey(id string, actor Actor) bool {
	return strict.ValidUUID(id) && actor.Valid()
}

// Profile defines the shared queue, schema version, size bound, result TTL,
// and filter validator for an export type T.
type Profile[T any] struct {
	// Queue names the River queue used for export generation and reconciliation.
	Queue string
	// IntentVersion tags stored JSON inputs so workers reject incompatible schemas.
	IntentVersion int64
	// MaxResultBytes caps generated export payload size (at most 1 MiB).
	MaxResultBytes int
	// ResultTTL sets how long succeeded result bytes stay downloadable; must be a positive multiple of 1µs.
	ResultTTL time.Duration
	// Validate reports whether a filter value satisfies domain invariants.
	Validate func(T) bool
}

// Valid reports whether all Profile bounds and callbacks are configured within
// supported limits.
func (p Profile[T]) Valid() bool {
	return enqueue.ValidQueue(p.Queue) &&
		p.IntentVersion > 0 &&
		p.MaxResultBytes > 0 &&
		p.MaxResultBytes <= maxResultBytes &&
		p.ResultTTL > 0 &&
		p.ResultTTL%time.Microsecond == 0 &&
		p.Validate != nil
}

type storedInput[T any] struct {
	Filter          T               `json:"filter"`
	ResultTTLMicros int64           `json:"lifetime_us"`
	Request         *requestBinding `json:"request,omitzero"`
}

type requestBinding struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
}

func (r requestBinding) valid() bool {
	return strict.ValidUUID(r.Key) && idempotency.ValidOperation(r.Operation)
}

func (p Profile[T]) encode(filter T, req *requestBinding) ([]byte, error) {
	raw, err := json.Marshal(storedInput[T]{
		Filter:          filter,
		ResultTTLMicros: p.ResultTTL.Microseconds(),
		Request:         req,
	})
	if err != nil || len(raw) > maxInputBytes {
		return nil, postgres.ErrTarget
	}
	return raw, nil
}

// Restore strictly decodes and validates a stored export input payload for
// intentVersion, returning the filter and captured result TTL.
func (p Profile[T]) Restore(intentVersion int64, raw []byte) (T, time.Duration, error) {
	in, err := p.decode(intentVersion, raw)
	if err != nil {
		var zero T
		return zero, 0, err
	}
	return in.Filter, time.Duration(in.ResultTTLMicros) * time.Microsecond, nil
}

func (p Profile[T]) decode(intentVersion int64, raw []byte) (storedInput[T], error) {
	if !p.Valid() || intentVersion != p.IntentVersion || len(raw) > maxInputBytes {
		return storedInput[T]{}, postgres.ErrTarget
	}
	var in storedInput[T]
	if err := json.Unmarshal(raw, &in, json.RejectUnknownMembers(true)); err != nil {
		return storedInput[T]{}, postgres.ErrTarget
	}
	if in.Request != nil && !in.Request.valid() {
		return storedInput[T]{}, postgres.ErrTarget
	}
	if in.ResultTTLMicros <= 0 || in.ResultTTLMicros > maxResultTTLMicros || !p.Validate(in.Filter) {
		return storedInput[T]{}, postgres.ErrTarget
	}
	return in, nil
}

// GenerateArgs carries the River job payload for generating one export run.
type GenerateArgs struct {
	ExportID string `json:"export_id"`
}

// Kind identifies export generation jobs in River.
func (GenerateArgs) Kind() string { return "generate_export" }

// ReconcileArgs carries the periodic River job payload that fails stopped runs
// and clears expired result bytes.
type ReconcileArgs struct{}

// Kind identifies export reconciliation jobs in River.
func (ReconcileArgs) Kind() string { return "reconcile_exports" }

// InsertOpts configures single-attempt execution for periodic reconciliation.
func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{MaxAttempts: 1}
}
