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

const maxInputBytes = 16 << 10

type Profile[T any] struct {
	Queue          string
	IntentVersion  int64
	MaxResultBytes int
	ResultTTL      time.Duration
	Validate       func(T) bool
}

func (p Profile[T]) Valid() bool {
	return enqueue.ValidQueue(p.Queue) && p.IntentVersion > 0 && p.MaxResultBytes > 0 && p.MaxResultBytes <= 1<<20 &&
		p.ResultTTL > 0 && p.ResultTTL%time.Microsecond == 0 && p.Validate != nil
}

type input[T any] struct {
	Filter          T        `json:"filter"`
	ResultTTLMicros int64    `json:"lifetime_us"`
	Request         *request `json:"request,omitzero"`
}

type request struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
}

func (p Profile[T]) encode(filter T, req *request) ([]byte, error) {
	raw, err := json.Marshal(input[T]{Filter: filter, ResultTTLMicros: p.ResultTTL.Microseconds(), Request: req})
	if err != nil || len(raw) > maxInputBytes {
		return nil, postgres.ErrTarget
	}
	return raw, nil
}

func (p Profile[T]) Restore(intentVersion int64, raw []byte) (T, time.Duration, error) {
	in, err := p.decode(intentVersion, raw)
	return in.Filter, time.Duration(in.ResultTTLMicros) * time.Microsecond, err
}

func (p Profile[T]) decode(intentVersion int64, raw []byte) (input[T], error) {
	if !p.Valid() || intentVersion != p.IntentVersion || len(raw) > maxInputBytes {
		return input[T]{}, postgres.ErrTarget
	}
	var in input[T]
	if err := json.Unmarshal(raw, &in, json.RejectUnknownMembers(true)); err != nil {
		return input[T]{}, postgres.ErrTarget
	}
	if in.Request != nil && (!strict.ValidUUID(in.Request.Key) || !idempotency.ValidOperation(in.Request.Operation)) {
		return input[T]{}, postgres.ErrTarget
	}
	if in.ResultTTLMicros <= 0 || in.ResultTTLMicros > math.MaxInt64/int64(time.Microsecond) || !p.Validate(in.Filter) {
		return input[T]{}, postgres.ErrTarget
	}
	return in, nil
}

type GenerateArgs struct {
	ExportID string `json:"export_id"`
}

func (GenerateArgs) Kind() string { return "generate_export" }

type ReconcileArgs struct{}

func (ReconcileArgs) Kind() string { return "reconcile_exports" }

func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{MaxAttempts: 1}
}
