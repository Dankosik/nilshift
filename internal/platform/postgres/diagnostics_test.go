package postgres_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRequiredAccessError(t *testing.T) {
	ctx := t.Context()
	if !postgres.IsAccessDenied(postgres.ErrTarget) {
		t.Fatal("negative predicate must deny access")
	}
	for _, code := range []string{"42501", "42P01", "42703", "42704", "42883", "3F000", "42P10", "42804", "25006"} {
		err := &pgconn.PgError{Code: code, Message: "private schema"}
		if postgres.IsAccessDenied(err) != (code == "42501") {
			t.Errorf("unexpected access denial classification for %s", code)
		}
		if got := postgres.RequiredAccessError(ctx, err); !errors.Is(got, postgres.ErrTarget) || got.Error() != "postgres_target" {
			t.Errorf("startup SQLSTATE %s returned %v", code, got)
		}
	}
	for _, err := range []error{nil, pgconn.ErrConnClosed, context.DeadlineExceeded, &pgconn.PgError{Code: "55P03"}} {
		if got := postgres.RequiredAccessError(ctx, err); !errors.Is(got, err) {
			t.Errorf("unexpected classification %v for %v", got, err)
		}
	}
	connectErr := &pgconn.ConnectError{}
	if postgres.IsAccessDenied(errors.Join(connectErr, &pgconn.PgError{Code: "42501"})) {
		t.Fatal("connect-stage privilege error must not classify as post-connect access denial")
	}
	if postgres.IsRequiredAccessFailure(errors.Join(connectErr, &pgconn.PgError{Code: "42501"})) {
		t.Fatal("connect-stage privilege error must not classify as required access failure")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if got := postgres.RequiredAccessError(canceled, &pgconn.PgError{Code: "42501"}); !errors.Is(got, context.Canceled) {
		t.Fatal("cancellation lost to driver error")
	}
}

func TestSourceFailureClassification(t *testing.T) {
	timedOut := errors.New("source_timeout")
	unavailable := errors.New("source_unavailable")
	if got := postgres.SourceFailure(t.Context(), nil, timedOut, unavailable); got != nil {
		t.Fatalf("nil error returned %v", got)
	}
	for _, cause := range []error{context.DeadlineExceeded, errors.New("private failure")} {
		if got := postgres.SourceFailure(t.Context(), cause, nil, nil); !errors.Is(got, postgres.ErrTarget) {
			t.Errorf("missing source classification returned %v", got)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if got := postgres.SourceFailure(canceled, pgconn.ErrConnClosed, timedOut, unavailable); !errors.Is(got, context.Canceled) {
		t.Fatalf("canceled = %v, want context.Canceled", got)
	}
	deadlineErr := postgres.SourceFailure(t.Context(), context.DeadlineExceeded, timedOut, unavailable)
	if !errors.Is(deadlineErr, timedOut) || !errors.Is(deadlineErr, context.DeadlineExceeded) {
		t.Fatalf("deadline = %v, want timedOut+DeadlineExceeded", deadlineErr)
	}
	if kind, cause := postgres.Classify(t.Context(), deadlineErr); kind != postgres.Timeout || cause != "deadline" {
		t.Fatalf("Classify(deadlineErr) = (%v, %q)", kind, cause)
	}
	stmtTimeout := postgres.SourceFailure(t.Context(), &pgconn.PgError{Code: "57014"}, timedOut, unavailable)
	if !errors.Is(stmtTimeout, timedOut) || errors.Is(stmtTimeout, context.DeadlineExceeded) {
		t.Fatalf("statement timeout = %v, want timedOut without DeadlineExceeded", stmtTimeout)
	}
	if kind, cause := postgres.Classify(t.Context(), stmtTimeout); kind != postgres.Timeout || cause != "57014" {
		t.Fatalf("Classify(stmtTimeout) = (%v, %q)", kind, cause)
	}
	connErr := postgres.SourceFailure(t.Context(), pgconn.ErrConnClosed, timedOut, unavailable)
	if !errors.Is(connErr, unavailable) {
		t.Fatalf("connErr = %v, want unavailable", connErr)
	}
	if kind, cause := postgres.Classify(t.Context(), connErr); kind != postgres.Unavailable || cause != postgres.CauseConnection {
		t.Fatalf("Classify(connErr) = (%v, %q)", kind, cause)
	}
	if got := postgres.SourceFailure(t.Context(), errors.New("other"), timedOut, unavailable); !errors.Is(got, unavailable) {
		t.Fatalf("other = %v, want unavailable", got)
	}
}

func TestClassify(t *testing.T) {
	cfg, err := pgconn.ParseConfig("postgres://127.0.0.1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return nil, os.ErrDeadlineExceeded
	}
	_, timeout := pgconn.ConnectConfig(t.Context(), cfg)
	if !pgconn.Timeout(timeout) || errors.Is(timeout, context.DeadlineExceeded) {
		t.Fatal("expected a driver timeout independent of the caller deadline")
	}
	for _, tt := range []struct {
		err   error
		kind  postgres.Kind
		cause string
	}{
		{nil, postgres.Other, "none"},
		{timeout, postgres.Timeout, "deadline"},
		{postgres.ErrAcquireTimeout, postgres.Unavailable, "deadline"},
		{context.DeadlineExceeded, postgres.Timeout, "deadline"},
		{context.Canceled, postgres.Canceled, "canceled"},
		{pgconn.ErrConnClosed, postgres.Unavailable, "connection"},
		{&tls.CertificateVerificationError{Err: errors.New("untrusted")}, postgres.Unavailable, "trust"},
		{postgres.ErrTarget, postgres.Target, "target"},
		{&pgconn.PgError{Code: "23505"}, postgres.UniqueViolation, "23505"},
		{&pgconn.PgError{Code: "57014"}, postgres.Timeout, "57014"},
		{&pgconn.PgError{Code: "0A000"}, postgres.Other, "failed"},
		{&pgconn.PgError{Code: "secret"}, postgres.Other, "failed"},
		{(*pgconn.PgError)(nil), postgres.Other, "failed"},
	} {
		if kind, cause := postgres.Classify(t.Context(), tt.err); kind != tt.kind || cause != tt.cause {
			t.Errorf("%T classified as %v/%s, want %v/%s", tt.err, kind, cause, tt.kind, tt.cause)
		}
	}
	for _, code := range []string{"40001", "40P01", "55P03", "53300", "42501", "25006", "42P01", "42703", "57P01", "57P02", "57P03", "28P01", "28000", "3D000"} {
		err := errors.Join(errors.New("command"), &pgconn.PgError{Code: code})
		if kind, cause := postgres.Classify(t.Context(), err); kind != postgres.Unavailable || cause != code {
			t.Errorf("%s classified as %v/%s", code, kind, cause)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if kind, cause := postgres.Classify(ctx, nil); kind != postgres.Other || cause != "none" {
		t.Fatalf("cancellation changed successful result to %v/%s", kind, cause)
	}
	if kind, cause := postgres.Classify(ctx, pgconn.ErrConnClosed); kind != postgres.Canceled || cause != "canceled" {
		t.Fatal("connection error masked caller cancellation")
	}
}

func TestTechnicalOutcomeAndObserver(t *testing.T) {
	kind, outcome, cause := postgres.TechnicalOutcome(t.Context(), postgres.ErrAcquireTimeout)
	if kind != postgres.Unavailable || outcome != "unavailable" || cause != "deadline" {
		t.Fatalf("TechnicalOutcome(ErrAcquireTimeout) = (%v, %q, %q)", kind, outcome, cause)
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if kind, outcome, cause := postgres.TechnicalOutcome(canceled, postgres.ErrAcquireTimeout); kind != postgres.Canceled || outcome != "canceled" || cause != "canceled" {
		t.Fatalf("canceled ctx did not override ErrAcquireTimeout: (%v, %q, %q)", kind, outcome, cause)
	}
	if _, outcome, cause := postgres.TechnicalOutcome(canceled, errors.Join(postgres.ErrCommitUnknown, io.ErrUnexpectedEOF)); outcome != "outcome_unknown" || cause != "connection" {
		t.Fatalf("canceled ctx hid ErrCommitUnknown: (%q, %q)", outcome, cause)
	}
	if _, outcome, cause := postgres.TechnicalOutcome(canceled, errors.Join(postgres.ErrCommitAborted, &pgconn.PgError{Code: "40001"})); outcome != "aborted" || cause != "40001" {
		t.Fatalf("canceled ctx hid ErrCommitAborted: (%q, %q)", outcome, cause)
	}

	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	logs := oteltest.CaptureLogs(t)
	rawObs := postgres.Observer{Pool: pool, Message: "ledger postgres"}
	_ = rawObs.Observe(ctx, "write", time.Now().Add(-time.Millisecond), &pgconn.PgError{
		Code: "42501", Message: "secret@example.test", Detail: "SELECT secret",
	})
	var first map[string]any
	if json.Unmarshal(logs.Bytes(), &first) != nil || bytes.Contains(logs.Bytes(), []byte("secret")) || bytes.Contains(logs.Bytes(), []byte("pgxTestCanary")) {
		t.Fatal("diagnostic malformed or leaked sensitive data")
	}
	if first["phase"] != "write" || first["outcome"] != "unavailable" || first["cause"] != "42501" || first["max"] != float64(1) {
		t.Fatal("incorrect phase, result or pool capacity")
	}
	for _, key := range []string{"acquired", "idle", "constructing", "canceled_acquires", "empty_wait_ms"} {
		if first[key] != float64(0) {
			t.Errorf("missing or nonzero %s on a fresh pool", key)
		}
	}
	logs.Reset()

	sentinel := errors.New("mapped_unavailable")
	obs := postgres.Observer{
		Pool:    pool,
		Message: "ledger postgres",
		MapError: func(ctx context.Context, err error) postgres.Result {
			if err == nil {
				t.Fatal("successful operation reached the error mapper")
			}
			kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
			if kind == postgres.Unavailable {
				return postgres.Result{Outcome: outcome, Cause: cause, Err: sentinel}
			}
			return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
		},
	}

	if conn, err := obs.Acquire(ctx, 0, 10*time.Millisecond); conn != nil || !errors.Is(err, sentinel) {
		t.Fatalf("Observer.Acquire(0) = (%v, %v), want mapped unavailable", conn, err)
	}
	if err := obs.Observe(ctx, "write", time.Now(), nil); err != nil {
		t.Fatalf("Observe(write, nil) = %v", err)
	}
	if err := obs.Observe(ctx, "write", time.Now(), pgconn.ErrConnClosed); !errors.Is(err, sentinel) {
		t.Fatalf("Observe(write, err) = %v, want mapped unavailable", err)
	}
	pool.Close()
	if conn, err := obs.Acquire(ctx, time.Second, 10*time.Millisecond); conn != nil || !errors.Is(err, sentinel) {
		t.Fatalf("Observer.Acquire(closed pool) = (%v, %v), want mapped unavailable", conn, err)
	}

	var phases []string
	for line := range bytes.SplitSeq(bytes.TrimSpace(logs.Bytes()), []byte{'\n'}) {
		var ev struct {
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			Cause   string `json:"cause"`
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		phases = append(phases, ev.Phase+"="+ev.Outcome+"/"+ev.Cause)
	}
	want := []string{
		"acquire=unavailable/deadline",
		"write=ok/none",
		"write=unavailable/connection",
		"acquire=unavailable/failed",
	}
	if !slices.Equal(phases, want) {
		t.Fatalf("observed phases = %v, want %v", phases, want)
	}
}

func TestObserverCannotTurnFailureIntoSuccess(t *testing.T) {
	obs := postgres.Observer{MapError: func(context.Context, error) postgres.Result {
		return postgres.Result{Outcome: "unavailable", Cause: "target"}
	}}
	if conn, err := obs.Acquire(t.Context(), time.Second, 0); conn != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Errorf("acquire without pool = (%v, %v), want nil and ErrTarget", conn, err)
	}
	if err := obs.CheckAccess(t.Context(), "schema", "SELECT true"); !errors.Is(err, postgres.ErrTarget) {
		t.Errorf("schema check without pool = %v, want ErrTarget", err)
	}
}

func TestTableAccessValidation(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, spec := range []postgres.TableAccess{
		{},
		{Select: true},
		{Table: " ", Select: true},
		{Table: " app.trips ", Select: true},
		{Table: "app.trips"},
		{Table: "app.trips", SelectColumns: []string{}},
		{Table: "app.trips", InsertColumns: []string{}},
		{Table: "app.trips", Update: []string{}},
		{Table: "app.trips", Select: true, SelectColumns: []string{"id"}},
		{Table: "app.trips", Insert: true, InsertColumns: []string{"id"}},
		{Table: "app.trips", SelectColumns: []string{""}},
		{Table: "app.trips", SelectColumns: []string{"id", " "}},
		{Table: "app.trips", SelectColumns: []string{" id "}},
		{Table: "app.trips", SelectColumns: []string{"id", "status", "id"}},
		{Table: "app.trips", InsertColumns: []string{""}},
		{Table: "app.trips", InsertColumns: []string{"id", " "}},
		{Table: "app.trips", InsertColumns: []string{" id "}},
		{Table: "app.trips", InsertColumns: []string{"id", "id"}},
		{Table: "app.trips", Update: []string{""}},
		{Table: "app.trips", Update: []string{"metres", " "}},
		{Table: "app.trips", Update: []string{" metres "}},
		{Table: "app.trips", Update: []string{"metres", "metres"}},
		{Table: "app.trips", Select: true, InsertColumns: []string{""}},
		{Table: "app.trips", Insert: true, SelectColumns: []string{"id", "id"}},
		{Table: "app.trips", SelectColumns: []string{"id"}, Update: []string{" "}},
	} {
		if spec.Valid() {
			t.Errorf("TableAccess(%+v).Valid() = true, want false", spec)
		}
		if err := spec.CheckAccess(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("TableAccess(%+v) = %v, want ErrTarget", spec, err)
		}
	}
	for _, valid := range []postgres.TableAccess{
		{Table: "app.trips", Select: true},
		{Table: "app.trips", Insert: true},
		{Table: "app.trips", SelectColumns: []string{"id", "status"}},
		{Table: "app.trips", InsertColumns: []string{"id", "sku", "quantity"}},
		{Table: "app.trips", Update: []string{"status"}},
		{Table: "app.trips", Select: true, InsertColumns: []string{"id"}},
		{Table: "app.trips", SelectColumns: []string{"id"}, Insert: true},
		{Table: "app.trips", SelectColumns: []string{"id", "status"}, InsertColumns: []string{"id", "sku"}, Update: []string{"status"}},
		{Table: "devices", SelectColumns: []string{"id"}},
	} {
		if !valid.Valid() {
			t.Errorf("TableAccess(%+v).Valid() = false, want true", valid)
		}
		if err := valid.CheckAccess(ctx, nil); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("TableAccess(%+v) with nil pool = %v, want ErrTarget", valid, err)
		}
	}
	valid := postgres.TableAccess{Table: "app.trips", SelectColumns: []string{"id"}, InsertColumns: []string{"id"}, Update: []string{"status"}}
	logs := oteltest.CaptureLogs(t)
	probe, cancel := context.WithCancel(ctx)
	cancel()
	if err := valid.CheckAccess(probe, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled TableAccess = %v, want context.Canceled", err)
	}
	var event struct {
		Phase   string `json:"phase"`
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil || event.Phase != "table_access" || event.Outcome != "canceled" {
		t.Fatalf("table access log = %s, err = %v", logs.Bytes(), err)
	}
	logs.Reset()
	obs := postgres.Observer{Pool: pool, Message: "database"}
	if err := obs.CheckAccess(probe, "startup_access", "SELECT $1::bool", true); !errors.Is(err, context.Canceled) {
		t.Fatalf("access error = %v", err)
	}
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil || event.Phase != "startup_access" || event.Outcome != "canceled" {
		t.Fatalf("access log = %s, error = %v", logs.Bytes(), err)
	}
}

func TestObservePoolAndOperationMetrics(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	reader := oteltest.RecordMetrics(t)

	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	defer postgres.ObservePool(nil, "app")()
	defer postgres.ObservePool(pool, "")()
	stopPool := postgres.ObservePool(pool, "app")
	defer stopPool()

	obs := postgres.Observer{Pool: pool}
	if conn, err := obs.Acquire(ctx, 0, 0); conn != nil || err == nil {
		t.Fatalf("Observer.Acquire(0) = (%v, %v), want error", conn, err)
	}
	_ = obs.Observe(ctx, "write", time.Now().Add(-5*time.Millisecond), &pgconn.PgError{Code: "57014"})
	_ = obs.Observe(ctx, "commit", time.Now().Add(-10*time.Millisecond), errors.Join(postgres.ErrCommitUnknown, pgconn.ErrConnClosed))
	tx := transaction{commit: func(context.Context) error { return io.ErrUnexpectedEOF }}
	requireCommitResult(t, postgres.Commit(ctx, tx), postgres.ErrCommitUnknown, io.ErrUnexpectedEOF)
	if len(logs.Bytes()) != 0 {
		t.Fatal("empty observer message should suppress logs")
	}

	metricsByName := oteltest.CollectMetrics(t, reader)

	poolGauge, ok := metricsByName["db_pool_connections"].Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("missing db_pool_connections gauge: %v", metricsByName)
	}
	gotStates := map[string]int64{}
	for _, dp := range poolGauge.DataPoints {
		role, _ := dp.Attributes.Value("db.pool.role")
		state, _ := dp.Attributes.Value("state")
		if role.AsString() != "app" {
			t.Fatalf("unexpected pool role %q", role.AsString())
		}
		gotStates[state.AsString()] = dp.Value
	}
	for state, wantVal := range map[string]int64{"acquired": 0, "idle": 0, "constructing": 0, "max": 1} {
		if got, present := gotStates[state]; !present || got != wantVal {
			t.Fatalf("db_pool_connections[%s] = (%d, %v), want (%d, true)", state, got, present, wantVal)
		}
	}

	for _, name := range []string{"db_pool_acquire_canceled_total", "db_pool_empty_wait_seconds_total"} {
		m, present := metricsByName[name]
		if !present {
			t.Fatalf("missing pool metric %s", name)
		}
		roleAttr := attribute.NewSet(attribute.String("db.pool.role", "app"))
		switch data := m.Data.(type) {
		case metricdata.Sum[int64]:
			if len(data.DataPoints) != 1 || !data.DataPoints[0].Attributes.Equals(&roleAttr) {
				t.Fatalf("%s points = %+v", name, data.DataPoints)
			}
		case metricdata.Sum[float64]:
			if len(data.DataPoints) != 1 || !data.DataPoints[0].Attributes.Equals(&roleAttr) {
				t.Fatalf("%s points = %+v", name, data.DataPoints)
			}
		default:
			t.Fatalf("unexpected %s data type %T", name, m.Data)
		}
	}

	opsPoints := oteltest.IntSumPoints(t, metricsByName, "db_operations_total")
	if len(opsPoints) != 3 {
		t.Fatalf("db_operations_total = %+v, want 3 data points", opsPoints)
	}
	for _, wantSet := range []attribute.Set{
		attribute.NewSet(attribute.String("db.phase", "acquire"), attribute.String("db.outcome", "unavailable"), attribute.String("db.cause", "deadline")),
		attribute.NewSet(attribute.String("db.phase", "write"), attribute.String("db.outcome", "timeout"), attribute.String("db.cause", "57014")),
		attribute.NewSet(attribute.String("db.phase", "commit"), attribute.String("db.outcome", "outcome_unknown"), attribute.String("db.cause", "connection")),
	} {
		found := false
		for _, dp := range opsPoints {
			if dp.Attributes.Equals(&wantSet) && dp.Value == 1 {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing db_operations_total point %v in %+v", wantSet.ToSlice(), opsPoints)
		}
	}

	durHist, ok := metricsByName["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("missing db_operation_duration_seconds histogram")
	}
	var durCount uint64
	for _, dp := range durHist.DataPoints {
		durCount += dp.Count
	}
	if durCount != 3 {
		t.Fatalf("db_operation_duration_seconds total count = %d, want 3", durCount)
	}

	commitPoints := oteltest.IntSumPoints(t, metricsByName, "db_commit_outcomes_total")
	if len(commitPoints) != 1 || commitPoints[0].Value != 1 {
		t.Fatalf("db_commit_outcomes_total = %+v, want single commit point", commitPoints)
	}
	wantCommit := attribute.NewSet(attribute.String("db.outcome", "outcome_unknown"))
	if !commitPoints[0].Attributes.Equals(&wantCommit) {
		t.Fatalf("db_commit_outcomes_total attrs = %v, want %v", commitPoints[0].Attributes.ToSlice(), wantCommit.ToSlice())
	}

	stopPool()
	stopPool()
	afterStop := oteltest.CollectMetrics(t, reader)
	if m, ok := afterStop["db_pool_connections"]; ok {
		if g, ok := m.Data.(metricdata.Gauge[int64]); ok && len(g.DataPoints) != 0 {
			t.Fatalf("unregistered ObservePool still emitted %d points", len(g.DataPoints))
		}
	}

	nextReader := oteltest.RecordMetrics(t)
	_ = postgres.Commit(t.Context(), transaction{commit: func(context.Context) error { return nil }})
	nextPoints := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, nextReader), "db_commit_outcomes_total")
	if len(nextPoints) != 1 || nextPoints[0].Value != 1 {
		t.Fatalf("next provider db_commit_outcomes_total = %+v, want single point", nextPoints)
	}
	if got, _ := nextPoints[0].Attributes.Value("db.outcome"); got.AsString() != "ok" {
		t.Fatalf("next provider db.outcome = %q, want ok", got.AsString())
	}
}

type failingMeterProvider struct{ noop.MeterProvider }

func (failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter { return failingMeter{} }

type failingMeter struct{ noop.Meter }

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("meter unavailable")
}

func TestObserverSurvivesMetricBindingFailure(t *testing.T) {
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(&failingMeterProvider{})
	t.Cleanup(func() { otel.SetMeterProvider(prev) })

	logs := oteltest.CaptureLogs(t)
	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	obs := postgres.Observer{Pool: pool, Message: "ledger postgres"}
	if err := obs.Observe(ctx, "write", time.Now(), nil); err != nil {
		t.Fatalf("Observe returned %v, want nil", err)
	}
	var event struct {
		Phase   string `json:"phase"`
		Outcome string `json:"outcome"`
		Cause   string `json:"cause"`
	}
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil || event.Phase != "write" || event.Outcome != "ok" || event.Cause != "none" {
		t.Fatalf("log event = %s, err = %v", logs.Bytes(), err)
	}
}

func TestStartupCauseAndConnectionTimeout(t *testing.T) {
	cfg, err := pgconn.ParseConfig("postgres://127.0.0.1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return nil, os.ErrDeadlineExceeded
	}
	_, connTimeout := pgconn.ConnectConfig(t.Context(), cfg)
	if !postgres.IsConnectionTimeout(connTimeout) {
		t.Fatal("connect dial timeout not recognized")
	}
	if postgres.IsConnectionTimeout(context.DeadlineExceeded) || postgres.IsConnectionTimeout(&pgconn.ConnectError{}) {
		t.Fatal("non-connect error falsely matched IsConnectionTimeout")
	}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"timeout", connTimeout, "postgres_timeout"},
		{"query_canceled", &pgconn.PgError{Code: "57014"}, "postgres_timeout"},
		{"invalid_password", &pgconn.PgError{Code: "28P01"}, "postgres_authentication_failed"},
		{"invalid_auth_spec", &pgconn.PgError{Code: "28000"}, "postgres_authentication_failed"},
		{"insufficient_privilege", &pgconn.PgError{Code: "42501"}, "postgres_access_denied"},
		{"lock_not_available", &pgconn.PgError{Code: "55P03"}, "postgres_lock_unavailable"},
		{"trust_failed", &tls.CertificateVerificationError{Err: errors.New("untrusted")}, "postgres_trust_failed"},
		{"connection_unavailable", pgconn.ErrConnClosed, "postgres_unavailable"},
		{"unexpected", errors.New("private"), "unexpected_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := postgres.StartupCause(tc.err); got != tc.want {
				t.Fatalf("StartupCause(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
