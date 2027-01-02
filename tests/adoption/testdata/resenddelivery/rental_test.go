package rentals

import (
	"context"
	"embed"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/mail/mailjob"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/mail/resenddelivery/schema"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/mail/mailstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/resendpost"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
)

//go:embed queue/*.sql mail/*.sql tracked/*.sql
var snapshots embed.FS

func TestRentalReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	config := func(role string) postgres.Config {
		raw, err := os.ReadFile(role + ".json")
		check(err)
		var c postgres.Config
		check(json.Unmarshal(raw, &c))
		return c
	}
	snapshot := func(name string) migrate.Input {
		files, err := fs.Sub(snapshots, name)
		check(err)
		return migrate.Input{FS: files}
	}
	queue, mail := snapshot("queue"), snapshot("mail")
	plan := mailmigrate.AppProducer("rentals", queue, mail)
	plan.Config = config("migrator")
	_, err := migrate.Run(ctx, plan)
	check(err)
	app, err := postgres.NewPool(ctx, "rentals", config("app"))
	check(err)
	defer app.Close()
	check(mailstate.CheckAccess(ctx, app))
	if _, err := mailstate.Current(ctx, app, "missing"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing delivery: %v", err)
	}
	pool, err := postgres.NewWorkerPool(ctx, "rentals", config("worker"))
	check(err)
	defer pool.Close()
	var enqueue func(context.Context, pgx.Tx, string) error
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		enqueue, err = mailjob.Attach(scope, app, ready)
		return err
	})
	defer func() { check(life.Close(ctx)) }()
	check(err)
	check(life.CheckAccess(ctx))
	dir := t.TempDir()
	put := func(name, data string) string {
		path := dir + "/" + name
		check(os.WriteFile(path, []byte(data), 0o600))
		return path
	}
	var calls atomic.Int32
	accepted := make(chan string, 2)
	release := make(chan struct{})
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/emails" || r.Header.Get("Authorization") != "Bearer send-only" {
			w.WriteHeader(403)
			return
		}
		n := calls.Add(1)
		select {
		case accepted <- r.Header.Get("Idempotency-Key"):
		case <-r.Context().Done():
			return
		}
		if n == 2 {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"mail_%d"}`, n)
	}))
	defer provider.Close()
	cfg := resenddelivery.Config{}
	cfg.Mail = resend.Config{
		From: "desk@example.test", BaseURL: provider.URL, APIKeyFile: put("send", "send-only"),
		CAFile: put("ca", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}))),
	}
	send := func(run func(context.Context) error, confirm func(string), condition string) string {
		t.Helper()
		rental := uuid.New().String()
		check(postgres.Transact(ctx, app, func(tx pgx.Tx) error { return enqueue(ctx, tx, rental) }))
		pending, err := mailstate.Current(ctx, app, "ready/"+rental)
		check(err)
		if pending != (mailstate.Result{Status: mailstate.Pending}) {
			t.Fatalf("before submission: %+v", pending)
		}
		work, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		var runErr error
		go func() {
			defer close(done)
			runErr = run(work)
		}()
		defer func() {
			stop()
			<-done
			check(runErr)
		}()
		var id string
		select {
		case id = <-accepted:
		case <-done:
			t.Fatal("worker stopped before submission")
		case <-ctx.Done():
			t.Fatal("send not observed")
		}
		if confirm != nil {
			confirm(id)
		}
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			var ok bool
			check(pool.QueryRow(ctx, condition, id).Scan(&ok))
			if ok {
				return rental
			}
			select {
			case <-ticker.C:
			case <-done:
				t.Fatal("worker stopped before delivery settled")
			case <-ctx.Done():
				t.Fatal("delivery did not settle")
			}
		}
	}
	ordinary := resendworker.Local{CheckAccess: letters.CheckAccess, PrepareTx: letters.PrepareTx}
	first := send(func(ctx context.Context) error { return ordinary.RunWithConfig(ctx, pool, cfg.Config) }, nil,
		`SELECT status='sent' AND to_regclass('app.mail_delivered') IS NULL FROM app.mail_deliveries WHERE delivery_id=$1`)
	acceptedOnly := mailstate.Result{Status: mailstate.Sent, Accepted: true}
	result, err := mailstate.Current(ctx, app, "ready/"+first)
	check(err)
	if result != acceptedOnly {
		t.Fatalf("ordinary delivery: %+v", result)
	}
	tracked := schema.AppProducer("rentals", queue, mail, snapshot("tracked").FS)
	tracked.Config = plan.Config
	_, err = migrate.Run(ctx, tracked)
	check(err)
	cfg.Source = resendhook.Source{SourceID: "rentals:test", RecipientKeyFiles: map[string]string{"active": put("recipient", strings.Repeat("x", 32))}}
	key := []byte("signed rentals email")
	sub, err := resendpost.Prepare(cfg.Source, []string{put("sign", "whsec_"+base64.StdEncoding.EncodeToString(key))})
	check(err)
	pattern, handler, err := sub.SignedPOST(app, "POST /delivery", 4096, 500*time.Millisecond)(ctx)
	check(err)
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	second := send(func(ctx context.Context) error { return letters.Run(ctx, pool, cfg) }, func(id string) {
		defer close(release)
		body := fmt.Sprintf(`{"type":"email.delivered","created_at":"2026-03-04T18:35:12Z","data":{"email_id":"mail_2","to":[%q],"tags":{"delivery_id":%q}}}`, recipient, id)
		for _, event := range []string{"msg_first", "msg_second"} {
			request := httptest.NewRequestWithContext(ctx, "POST", "/delivery", strings.NewReader(body))
			request.Header = svixtest.Headers(key, event, time.Now(), []byte(body))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if response.Code != http.StatusOK {
				t.Fatalf("intake %d", response.Code)
			}
		}
	}, `SELECT count(*)=1 AND (SELECT count(*)=2 FROM app.webhook_events WHERE state='completed' AND reference=$1::uuid::text)
		FROM app.mail_delivered JOIN app.mail_deliveries USING(delivery_id) WHERE delivery_id=$1 AND provider_message_id='mail_2'`)
	if calls.Load() != 2 {
		t.Fatalf("sends %d", calls.Load())
	}
	check(mailstate.CheckAccess(ctx, app))
	result, err = mailstate.Current(ctx, app, "ready/"+first)
	check(err)
	if result != acceptedOnly {
		t.Fatalf("historical acceptance: %+v", result)
	}
	result, err = mailstate.Current(ctx, app, "ready/"+second)
	check(err)
	want := time.Date(2026, 3, 4, 18, 35, 12, 0, time.UTC)
	if result.Status != mailstate.Sent || !result.Accepted || !result.Delivered || result.UnderReview ||
		result.DeliveredAt == nil || !result.DeliveredAt.Equal(want) {
		t.Fatalf("tracked delivery: %+v", result)
	}
	var pickup time.Time
	check(app.QueryRow(ctx, "SELECT started_at FROM app.pickup WHERE rental_id=$1", second).Scan(&pickup))
	if !pickup.Equal(want) {
		t.Fatalf("pickup started at %v", pickup)
	}
	_, err = pool.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason='send_conflict'
		WHERE delivery_id=(SELECT delivery_id FROM app.mail_deliveries WHERE delivery_key=$1)`, "ready/"+second)
	check(err)
	result, err = mailstate.Current(ctx, app, "ready/"+second)
	check(err)
	if !result.UnderReview || !result.Delivered || !result.Accepted {
		t.Fatalf("delivery under review: %+v", result)
	}
	if _, err := app.Exec(ctx, "SELECT recipient FROM app.resend_attempts"); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("application read private evidence: %v", err)
	}
	if _, err := app.Exec(ctx, "SELECT provider_message_id FROM app.mail_deliveries"); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("application read provider identifiers: %v", err)
	}
}
