package filecleanup_test

import (
	"context"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/files/filecleanup"
	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

type cleanupArgs struct{}

func (cleanupArgs) Kind() string { return "file_cleanup_test_v1" }

func validPolicy() filecleanup.Policy {
	return filecleanup.Policy{
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		ExpireTx: func(context.Context, pgx.Tx, int) (filecleanup.Expiry, error) {
			return filecleanup.Expiry{}, nil
		},
		PreviewSQL: "SELECT 0",
	}
}

func validS3(t *testing.T) s3store.Config {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	caPath := dir + "/ca"
	secretPath := dir + "/secret"
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretPath, []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	return s3store.Config{
		Endpoint:             srv.URL,
		Region:               "us-east-1",
		Bucket:               "files",
		CAFile:               caPath,
		AccessKeyIDFile:      secretPath,
		SecretAccessKeyFile:  secretPath,
		RequestTimeoutMillis: 1000,
	}
}

func TestOpenValidation(t *testing.T) {
	t.Parallel()
	policy := validPolicy()
	for _, deleteObjects := range []bool{false, true} {
		w, err := filecleanup.Open(nil, filecleanup.Config{DeleteObjects: deleteObjects}, policy)
		if w != nil || !errors.Is(err, jobs.ErrConfig) || jobs.StartupReason(err) != "configuration_invalid component=worker field=HistoryVerified reason=required" {
			t.Fatalf("delete=%v: want HistoryVerified required, got %v %v", deleteObjects, w, err)
		}
	}

	noCheck := policy
	noCheck.CheckAccess = nil
	noPreview := policy
	noPreview.PreviewSQL = ""
	blankPreview := policy
	blankPreview.PreviewSQL = " \t\n "
	noExpire := policy
	noExpire.ExpireTx = nil
	for _, tc := range []struct {
		name          string
		deleteObjects bool
		policy        filecleanup.Policy
	}{
		{"missing check", false, noCheck},
		{"missing preview", false, noPreview},
		{"blank preview", false, blankPreview},
		{"missing expire in delete mode", true, noExpire},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true, DeleteObjects: tc.deleteObjects}, tc.policy)
			if w != nil || !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("want ErrRegistry, got %v %v", w, err)
			}
		})
	}

	preview, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true}, noExpire)
	if err != nil || preview == nil {
		t.Fatalf("preview without expire or storage failed: %v %v", preview, err)
	}

	s3Cfg := validS3(t)
	for _, timeout := range []int64{jobs.DefaultJobTimeout.Milliseconds(), jobs.DefaultJobTimeout.Milliseconds() + 1} {
		bad := s3Cfg
		bad.RequestTimeoutMillis = timeout
		w, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true, DeleteObjects: true, S3: bad}, policy)
		if w != nil || !errors.Is(err, jobs.ErrConfig) || jobs.StartupReason(err) != "configuration_invalid component=worker field=S3.RequestTimeoutMillis reason=conflict" {
			t.Fatalf("timeout=%d: want conflict, got %v %v", timeout, w, err)
		}
	}

	if w, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true, DeleteObjects: true, S3: s3store.Config{RequestTimeoutMillis: 1000}}, policy); w != nil || !errors.Is(err, jobs.ErrConfig) || !errors.Is(err, s3store.ErrConfig) {
		t.Fatalf("invalid S3: got %v %v", w, err)
	}

	if w, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true, DeleteObjects: true, S3: s3Cfg}, policy); w != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope: want ErrRegistration, got %v %v", w, err)
	}

	var sealedScope *proc.Scope
	emptyResources, err := proc.Assemble(func(scope *proc.Scope) error {
		sealedScope = scope
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := emptyResources.Close(context.WithoutCancel(t.Context())); err != nil {
		t.Fatal(err)
	}
	if w, err := filecleanup.Open(sealedScope, filecleanup.Config{HistoryVerified: true, DeleteObjects: true, S3: s3Cfg}, policy); w != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("sealed scope: want ErrRegistration, got %v %v", w, err)
	}

	var opened *filecleanup.Worker
	resources, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		opened, err = filecleanup.Open(scope, filecleanup.Config{HistoryVerified: true, DeleteObjects: true, S3: s3Cfg}, policy)
		return err
	})
	if err != nil || opened == nil {
		t.Fatalf("valid delete worker failed: %v %v", opened, err)
	}
	if err := resources.Close(context.WithoutCancel(t.Context())); err != nil {
		t.Fatalf("close resources: %v", err)
	}
}

func TestRegisterAndBindValidation(t *testing.T) {
	t.Parallel()
	pool := postgrestest.UnreachablePool(t)
	opened, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true}, validPolicy())
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name     string
		registry *jobs.Registry
		queue    string
		pool     *pgxpool.Pool
		worker   *filecleanup.Worker
	}{
		{"nil registry", nil, "files", pool, opened},
		{"empty queue", jobs.NewRegistry(), "", pool, opened},
		{"nil pool", jobs.NewRegistry(), "files", nil, opened},
		{"nil worker", jobs.NewRegistry(), "files", pool, nil},
		{"zero worker", jobs.NewRegistry(), "files", pool, &filecleanup.Worker{}},
	} {
		t.Run("register/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if err := filecleanup.Register[cleanupArgs](tc.registry, tc.queue, tc.pool, tc.worker); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("want ErrRegistry, got %v", err)
			}
		})
	}

	checked := errors.New("checked")
	checkPolicy := validPolicy()
	checkPolicy.CheckAccess = func(context.Context, *pgxpool.Pool) error { return checked }
	checkPolicy.ExpireTx = nil
	checkedWorker, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true}, checkPolicy)
	if err != nil {
		t.Fatal(err)
	}
	reg := jobs.NewRegistry()
	reg.SetStopBudget(11*time.Second, 14*time.Second)
	if err := filecleanup.Register[cleanupArgs](reg, "files", pool, checkedWorker); err != nil {
		t.Fatalf("valid Register failed: %v", err)
	}
	if err := jobs.Run(t.Context(), pool, reg); !errors.Is(err, checked) {
		t.Fatalf("registered worker failed before access check: %v", err)
	}

	for _, tc := range []struct {
		name   string
		worker *filecleanup.Worker
		pool   *pgxpool.Pool
	}{
		{"nil worker", nil, pool},
		{"zero worker", &filecleanup.Worker{}, pool},
		{"nil pool", opened, nil},
	} {
		t.Run("bind/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if batch, err := tc.worker.Bind(t.Context(), tc.pool); batch != nil || !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("bind: batch=%t err=%v, want nil and ErrRegistry", batch != nil, err)
			}
		})
	}

	denied := errors.New("denied")
	policy := validPolicy()
	policy.CheckAccess = func(context.Context, *pgxpool.Pool) error { return denied }
	rejected, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true}, policy)
	if err != nil {
		t.Fatal(err)
	}
	if batch, err := rejected.Bind(t.Context(), pool); batch != nil || !errors.Is(err, denied) {
		t.Fatalf("bind: batch=%t err=%v, want nil and policy denial", batch != nil, err)
	}
}

func TestDeletionFailureReason(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{filecleanup.ErrDeleteDenied, "attachment_delete_denied"},
		{filecleanup.ErrDeleteUnknown, "attachment_delete_unknown"},
	} {
		reason, ok := errors.AsType[jobs.ReasonError](tc.err)
		if !ok || reason.JobReason() != tc.want || tc.err.Error() != tc.want {
			t.Fatalf("invalid reason for %q: ok=%v err=%q", tc.want, ok, tc.err)
		}
	}
}

func TestConfigAndWorkerRedaction(t *testing.T) {
	t.Parallel()
	s3Cfg := validS3(t)
	s3Cfg.Bucket = "bucket-canary"
	jobCfg := jobs.Config{
		Postgres: postgres.Config{
			Address:      "pg-canary.internal:5432",
			Database:     "db-canary",
			User:         "user-canary",
			PasswordFile: "/run/secrets/pg-password-canary",
		},
	}
	cfg := filecleanup.Config{
		Config:          jobCfg,
		S3:              s3Cfg,
		HistoryVerified: true,
		DeleteObjects:   true,
	}
	raw, err := json.Marshal(cfg)
	if err != nil || !strings.Contains(string(raw), "bucket-canary") {
		t.Fatalf("json.Marshal(Config) failed: %v %s", err, raw)
	}

	var worker *filecleanup.Worker
	resources, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		worker, err = filecleanup.Open(scope, cfg, validPolicy())
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := resources.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})

	if cfg.String() != "[redacted]" || cfg.GoString() != "filecleanup.Config{[redacted]}" {
		t.Fatalf("unexpected Config redaction: %q %q", cfg.String(), cfg.GoString())
	}
	if worker.String() != "[redacted]" || worker.GoString() != "filecleanup.Worker{[redacted]}" {
		t.Fatalf("unexpected Worker redaction: %q %q", worker.String(), worker.GoString())
	}

	var logs strings.Builder
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("cleanup",
		"cfg", cfg,
		"worker", worker,
		"nil_worker", (*filecleanup.Worker)(nil),
	)
	out := logs.String()
	for _, want := range []string{`"cfg":"[redacted]"`, `"worker":"[redacted]"`, `"nil_worker":"[redacted]"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %s in structured log: %s", want, out)
		}
	}

	var diag strings.Builder
	diag.WriteString(out)
	for _, v := range []any{cfg, worker, (*filecleanup.Worker)(nil)} {
		_, _ = fmt.Fprintf(&diag, "%v %+v %#v", v, v, v)
	}
	for _, canary := range []string{
		s3Cfg.Endpoint,
		s3Cfg.Bucket,
		s3Cfg.AccessKeyIDFile,
		s3Cfg.SecretAccessKeyFile,
		"pg-canary.internal",
		"db-canary",
		"user-canary",
		"pg-password-canary",
	} {
		if strings.Contains(diag.String(), canary) {
			t.Fatalf("sensitive marker %q leaked in diagnostics", canary)
		}
	}
}
