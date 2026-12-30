//go:build integration

package integration_test

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/jobs"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/stripepay"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

func TestStripeWorkerKeyDiagnostics(t *testing.T) {
	f := stripeWebhook(t, false)
	ctx := t.Context()
	for _, worker := range []struct {
		field string
		start func(string, http.RoundTripper) error
	}{
		{
			field: "WriteKeyFile",
			start: func(path string, transport http.RoundTripper) error {
				_, err := assembleStripe(t, f.worker, stripepay.WorkerConfig{AccountID: f.source.AccountID, WriteKeyFile: path}, stripepay.WorkerCommand(payworker.LocalSettlement(), transport))
				return err
			},
		},
		{
			field: "ReadKeyFile",
			start: func(path string, transport http.RoundTripper) error {
				_, err := assembleStripe(t, f.worker, stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: path}, stripepay.ReconcileCommand(payworker.LocalSettlement(), transport))
				return err
			},
		},
	} {
		t.Run(worker.field, func(t *testing.T) {
			const secret = "sk_live_key_config_canary"
			const file = "key_config_path_canary"
			path := filepath.Join(t.TempDir(), file)
			deny := stripeTransport(t, func(w http.ResponseWriter, _ *http.Request) {
				t.Error("attempted Stripe account lookup before checking startup prerequisites")
				w.WriteHeader(http.StatusBadRequest)
			})
			expect := func(reason string) {
				t.Helper()
				err := worker.start(path, deny)
				want := "configuration_invalid component=stripe field=" + worker.field + " reason=" + reason
				if diagnostic, ok := configerr.Diagnostic(err); !ok || diagnostic != want || !errors.Is(err, stripehook.ErrConfig) {
					t.Errorf("expected Stripe configuration error with diagnostic %q", want)
				}
				if rendered := fmt.Sprintf("%v %+v %#v", err, err, err); strings.Contains(rendered, secret) || strings.Contains(rendered, file) {
					t.Error("Stripe configuration error exposed the key or filename")
				}
			}
			expect("unreadable")
			check(t, os.WriteFile(path, []byte(secret), 0o600))
			expect("invalid")
			check(t, os.WriteFile(path, []byte("rk_test_key_config"), 0o600))
			_, err := f.db.Exec(ctx, "REVOKE SELECT ON app.stripe_intents FROM paystripe_worker")
			check(t, err)
			if err := worker.start(path, deny); !errors.Is(err, jobs.ErrAccess) {
				t.Errorf("expected settlement access failure, got %v", err)
			}
			_, err = f.db.Exec(ctx, "GRANT SELECT ON app.stripe_intents TO paystripe_worker")
			check(t, err)
			_, err = f.db.Exec(ctx, "ALTER TABLE app.stripe_intents RENAME TO missing_intents")
			check(t, err)
			missing := worker.start(path, deny)
			_, err = f.db.Exec(ctx, "ALTER TABLE app.missing_intents RENAME TO stripe_intents")
			check(t, err)
			if pg, ok := errors.AsType[*pgconn.PgError](missing); !ok || pg.Code != pgerrcode.UndefinedTable ||
				!errors.Is(missing, jobs.ErrAccess) || missing.Error() != jobs.ErrAccess.Error() {
				t.Errorf("missing settlement table lost its access classification or SQLSTATE: %v", missing)
			}
			allow := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/v1/account" || r.Header.Get("Authorization") != "Bearer rk_test_key_config" {
					t.Error("unexpected Stripe account lookup")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
			})
			check(t, worker.start(path, allow))
		})
	}
}

func TestStripeInquiryRequiresImmutableBinding(t *testing.T) {
	f := stripeWebhook(t, false)
	ctx := t.Context()
	cfg := stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}
	transport := inquiryTransport(t, func(http.ResponseWriter, *http.Request) {
		t.Error("startup attempted to read a payment")
	})
	for _, invalid := range []string{
		"REVOKE SELECT ON app.stripe_intents FROM paystripe_worker",
		"GRANT UPDATE(intent_id) ON app.stripe_intents TO paystripe_worker",
	} {
		_, err := f.db.Exec(ctx, invalid)
		check(t, err)
		if _, err := assembleStripe(t, f.worker, cfg, stripepay.ReconcileCommand(payworker.LocalSettlement(), transport)); err == nil {
			t.Errorf("inquiry admitted after %s", invalid)
		}
		_, err = f.db.Exec(ctx, "GRANT SELECT ON app.stripe_intents TO paystripe_worker; REVOKE UPDATE(intent_id) ON app.stripe_intents FROM paystripe_worker")
		check(t, err)
	}
	_, err := assembleStripe(t, f.worker, cfg, stripepay.ReconcileCommand(payworker.LocalSettlement(), transport))
	check(t, err)
}
