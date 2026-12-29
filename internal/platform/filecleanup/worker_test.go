package filecleanup_test

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/filecleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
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
	if err := os.WriteFile(dir+"/ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/secret", []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	return s3store.Config{
		Endpoint:             srv.URL,
		Region:               "us-east-1",
		Bucket:               "files",
		CAFile:               dir + "/ca",
		AccessKeyIDFile:      dir + "/secret",
		SecretAccessKeyFile:  dir + "/secret",
		RequestTimeoutMillis: 1000,
	}
}

func unusedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/unused")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestOpenValidation(t *testing.T) {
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
	noExpire := policy
	noExpire.ExpireTx = nil
	for _, tc := range []struct {
		name          string
		deleteObjects bool
		policy        filecleanup.Policy
	}{
		{"missing check", false, noCheck},
		{"missing preview", false, noPreview},
		{"missing expire in delete mode", true, noExpire},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
	pool := unusedPool(t)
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
			if err := filecleanup.Register[cleanupArgs](tc.registry, tc.queue, tc.pool, tc.worker); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("want ErrRegistry, got %v", err)
			}
		})
	}

	checked := errors.New("checked")
	checkPolicy := validPolicy()
	checkPolicy.CheckAccess = func(context.Context, *pgxpool.Pool) error { return checked }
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
			if err := tc.worker.Bind(t.Context(), tc.pool); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("want ErrRegistry, got %v", err)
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
	if err := rejected.Bind(t.Context(), pool); !errors.Is(err, denied) {
		t.Fatalf("want policy check error, got %v", err)
	}
	if _, err := rejected.Run(t.Context(), 1); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("failed Bind left worker bound: %v", err)
	}
}

func TestRunValidationAndReason(t *testing.T) {
	opened, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true}, validPolicy())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		worker *filecleanup.Worker
		limit  int
	}{
		{"nil worker", nil, 1},
		{"unbound worker", opened, 1},
		{"zero limit", opened, 0},
		{"negative limit", opened, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.worker.Run(t.Context(), tc.limit); !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("want ErrConfig, got %v", err)
			}
		})
	}

	reason, ok := errors.AsType[jobs.ReasonError](filecleanup.ErrDeleteUnknown)
	if !ok || reason.JobReason() != "attachment_delete_unknown" || filecleanup.ErrDeleteUnknown.Error() != "attachment_delete_unknown" {
		t.Fatalf("invalid ErrDeleteUnknown reason: ok=%v err=%q", ok, filecleanup.ErrDeleteUnknown)
	}
}
