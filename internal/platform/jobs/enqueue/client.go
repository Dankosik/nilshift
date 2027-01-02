// Package enqueue provides Layer 1 River helpers for transactional job
// insertion, transactional attempt completion, trace/correlation metadata
// propagation, and PostgreSQL enqueue privilege checks without pulling in
// worker runners.
package enqueue

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"
	"regexp"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/privileges"
	"example.com/backend/internal/platform/telemetry/correlation"
)

// MaxAttempts is the default maximum retry attempt count configured on River
// inserters and workers.
const MaxAttempts = 10

var queueName = regexp.MustCompile(`^[a-z0-9]+([_|-][a-z0-9]+)*$`)

// ValidQueue reports whether name is a valid River queue identifier (at most
// 64 lowercase alphanumeric characters separated by single hyphens or
// underscores).
func ValidQueue(name string) bool {
	return len(name) <= 64 && queueName.MatchString(name)
}

// RunnableStatesSQL is a SQL literal list of non-terminal, runnable River job
// states (available, running, scheduled, retryable).
const RunnableStatesSQL = "'" + string(rivertype.JobStateAvailable) + "','" + string(rivertype.JobStateRunning) +
	"','" + string(rivertype.JobStateScheduled) + "','" + string(rivertype.JobStateRetryable) + "'"

// TerminalStatesSQL is a SQL literal list of terminal River job states
// (cancelled, completed, discarded).
const TerminalStatesSQL = "'" + string(rivertype.JobStateCancelled) + "','" + string(rivertype.JobStateCompleted) +
	"','" + string(rivertype.JobStateDiscarded) + "'"

// InsertAccess is a SQL boolean predicate checking that the current database
// role holds the least-privilege sequence, function, table, and column grants
// required to insert jobs into app.river_job.
const InsertAccess = `has_sequence_privilege('app.river_job_id_seq', 'USAGE')
	AND has_function_privilege('app.river_job_state_in_bitmask(bit,app.river_job_state)', 'EXECUTE')
	AND has_table_privilege('app.river_job', 'SELECT')
	AND has_column_privilege('app.river_job', 'kind', 'UPDATE')
	AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'INSERT'))
		FROM unnest(ARRAY[` + privileges.JobInsertColumns + `]) AS col)`

// TraceMetadata holds correlation fields persisted in River job metadata by
// [TracePlugin] and restored when a worker executes the attempt.
type TraceMetadata struct {
	OperationRef string `json:"op_ref,omitzero"`
	Traceparent  string `json:"traceparent,omitzero"`
}

// TracePlugin returns a River insert middleware plugin that injects
// [correlation.OperationRef] and [correlation.Traceparent] into job metadata
// without overwriting caller-provided keys.
func TracePlugin() rivertype.Plugin {
	return river.JobInsertMiddlewareFunc(injectTraceMetadata)
}

// NewInserter constructs an insert-only River client scoped to schema "app"
// with [MaxAttempts] and [TracePlugin] for transactional InsertTx and
// InsertManyTx calls on a caller-owned [pgx.Tx].
func NewInserter() (*river.Client[pgx.Tx], error) {
	return river.NewClient(riverpgxv5.New(nil), &river.Config{
		Schema:      "app",
		MaxAttempts: MaxAttempts,
		Logger:      slog.New(slog.DiscardHandler),
		Plugins:     []rivertype.Plugin{TracePlugin()},
	})
}

func injectTraceMetadata(ctx context.Context, manyParams []*rivertype.JobInsertParams, doInner func(context.Context) ([]*rivertype.JobInsertResult, error)) ([]*rivertype.JobInsertResult, error) {
	meta := TraceMetadata{
		OperationRef: correlation.OperationRef(ctx),
		Traceparent:  correlation.Traceparent(ctx),
	}
	if meta == (TraceMetadata{}) {
		return doInner(ctx)
	}
	var defaults []byte
	for _, params := range manyParams {
		if len(params.Metadata) != 0 && string(params.Metadata) != "{}" {
			params.Metadata = mergeMetadata(params.Metadata, meta)
			continue
		}
		if defaults != nil {
			params.Metadata = slices.Clone(defaults)
			continue
		}
		encoded, err := json.Marshal(&meta)
		if err != nil {
			continue
		}
		defaults = encoded
		params.Metadata = encoded
	}
	return doInner(ctx)
}

func mergeMetadata(raw []byte, meta TraceMetadata) []byte {
	var data map[string]jsontext.Value
	if err := json.Unmarshal(raw, &data); err != nil || data == nil {
		return raw
	}
	fields := [2]struct{ key, value string }{
		{"op_ref", meta.OperationRef},
		{"traceparent", meta.Traceparent},
	}
	changed := false
	for _, field := range fields {
		if _, exists := data[field.key]; exists || field.value == "" {
			continue
		}
		value, err := json.Marshal(field.value)
		if err != nil {
			return raw
		}
		data[field.key] = value
		changed = true
	}
	if !changed {
		return raw
	}
	encoded, err := json.Marshal(data, json.Deterministic(true))
	if err != nil {
		return raw
	}
	return encoded
}
