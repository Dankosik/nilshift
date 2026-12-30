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

const MaxAttempts = 10

var queueName = regexp.MustCompile(`^[a-z0-9]+([_|-][a-z0-9]+)*$`)

func ValidQueue(name string) bool {
	return len(name) <= 64 && queueName.MatchString(name)
}

const RunnableStatesSQL = "'" + string(rivertype.JobStateAvailable) + "','" + string(rivertype.JobStateRunning) +
	"','" + string(rivertype.JobStateScheduled) + "','" + string(rivertype.JobStateRetryable) + "'"

const TerminalStatesSQL = "'" + string(rivertype.JobStateCancelled) + "','" + string(rivertype.JobStateCompleted) +
	"','" + string(rivertype.JobStateDiscarded) + "'"

const InsertAccess = `has_sequence_privilege('app.river_job_id_seq', 'USAGE')
	AND has_function_privilege('app.river_job_state_in_bitmask(bit,app.river_job_state)', 'EXECUTE')
	AND has_table_privilege('app.river_job', 'SELECT')
	AND has_column_privilege('app.river_job', 'kind', 'UPDATE')
	AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'INSERT'))
		FROM unnest(ARRAY[` + privileges.JobInsertColumns + `]) AS col)`

type TraceMetadata struct {
	OperationRef string `json:"op_ref,omitzero"`
	Traceparent  string `json:"traceparent,omitzero"`
}

func TracePlugin() rivertype.Plugin {
	return river.JobInsertMiddlewareFunc(injectTraceMetadata)
}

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
	changed := false
	for key, field := range map[string]string{"traceparent": meta.Traceparent, "op_ref": meta.OperationRef} {
		if _, exists := data[key]; exists || field == "" {
			continue
		}
		value, err := json.Marshal(field)
		if err != nil {
			return raw
		}
		data[key] = value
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
