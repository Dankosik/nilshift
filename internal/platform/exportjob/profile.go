package exportjob

import (
	"encoding/json/v2"
	"math"
	"time"

	"example.com/backend/internal/platform/postgres"
)

const maxInputBytes = 16 << 10

type Profile[T any] struct {
	Queue    string
	Version  int64
	MaxBytes int
	Lifetime time.Duration
	Validate func(T) bool
}

func (p Profile[T]) Valid() bool {
	return p.Queue != "" && p.Version > 0 && p.MaxBytes > 0 && p.MaxBytes <= 1<<20 &&
		p.Lifetime > 0 && p.Lifetime%time.Microsecond == 0 && p.Validate != nil
}

type input[T any] struct {
	Filter   T     `json:"filter"`
	Lifetime int64 `json:"lifetime_us"`
}

func (p Profile[T]) Restore(version int64, raw []byte) (T, time.Duration, error) {
	var zero T
	if !p.Valid() || version != p.Version || len(raw) > maxInputBytes {
		return zero, 0, postgres.ErrTarget
	}
	var in input[T]
	if err := json.Unmarshal(raw, &in, json.RejectUnknownMembers(true)); err != nil {
		return zero, 0, postgres.ErrTarget
	}
	if in.Lifetime <= 0 || in.Lifetime > math.MaxInt64/int64(time.Microsecond) || !p.Validate(in.Filter) {
		return zero, 0, postgres.ErrTarget
	}
	return in.Filter, time.Duration(in.Lifetime) * time.Microsecond, nil
}

type GenerateArgs struct {
	ExportID string `json:"export_id"`
}

func (GenerateArgs) Kind() string { return "generate_export" }

type ReconcileArgs struct{}

func (ReconcileArgs) Kind() string { return "reconcile_exports" }

type GenerateJobArgs interface {
	~struct {
		ExportID string `json:"export_id"`
	}
	Kind() string
}
