//go:build integration && typescript

package integration_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"uuid"

	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/internal/app"
	"example.com/backend/tests/integration/payments/internal/svc"
)

func TestTypeScriptClient(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	opts := payments.LocalMigrations()
	opts.Config = cluster.Config("payments_migrator")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
	paymentSvc, err := svc.New(openPool(t, "payments", cluster.Config("payments_app")))
	check(t, err)
	check(t, paymentSvc.CheckSchema(t.Context()))
	check(t, paymentSvc.CheckAccess(t.Context()))
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	api, err := app.Mount(service.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 2,
	}, paymentSvc, actor)
	check(t, err)

	var first atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !first.Swap(true) {
			reply := httptest.NewRecorder()
			api.ServeHTTP(reply, r)
			if reply.Code != http.StatusAccepted {
				t.Errorf("first payment status = %d, want 202", reply.Code)
			}
			panic(http.ErrAbortHandler)
		}
		api.ServeHTTP(w, r)
	}))
	defer server.Close()

	cmd := exec.CommandContext(t.Context(), "node", "pay.ts", server.URL)
	cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Payments client: %v\n%s", err, out)
	}
	admin := connectAdmin(t, t.Context(), cluster.AdminDSN("payments"))
	var once bool
	check(t, admin.QueryRow(t.Context(), `SELECT (SELECT count(*)=1 FROM app.payments)
		AND (SELECT count(*)=1 FROM app.request_receipt)
		AND (SELECT count(*)=1 FROM app.river_job WHERE kind='payment_settle_v1')`).Scan(&once))
	if !once {
		t.Fatal("expected one payment, one receipt and one settlement job")
	}
}
