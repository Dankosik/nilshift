//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	"example.com/backend/internal/platform/mail/smtpworker"
	"example.com/backend/internal/platform/mail/template"
	"example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestExportAndMail(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "reports", "app,worker")
	schema := func(path string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(pgtest.ReadSQL(t, "internal/platform/"+path))}
	}
	opts := jobsmigrate.AppProducer("reports", migrate.Input{FS: fstest.MapFS{
		"00001_river.sql":   schema("jobs/migrate/schema.sql"),
		"00002_enqueue.sql": schema("jobs/migrate/enqueue_app.sql"),
		"00003_exports.sql": schema("exportjob/schema.sql"),
		"00004_mail.sql":    schema("mail/enqueue/schema.sql"),
	}})
	opts.Config = c.Config("reports_migrator")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
	db, err := pgx.Connect(t.Context(), c.AdminDSN("reports"))
	check(t, err)
	defer func() { _ = db.Close(t.Context()) }()
	startup, end := context.WithTimeout(t.Context(), 5*time.Second)
	defer end()
	pool, err := postgres.NewWorkerPool(startup, "reports", c.Config("reports_worker"))
	check(t, err)
	defer pool.Close()

	t.Run("reject_array_as_export_input", func(t *testing.T) {
		queueReportAndReceipt(t, db)
		_, err := db.Exec(t.Context(), `UPDATE app.export_runs SET input='["filter","lifetime_us"]'`)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
			t.Fatalf("expected export input constraint violation, got %v", err)
		}
	})

	for _, order := range []string{"mail_first", "export_first"} {
		t.Run(order, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			registerMail, sink := reportMail(t)
			active := make(chan struct{})
			release := make(chan struct{})
			reports := exportworker.Workers[struct{}]{
				Pool: pool,
				Profile: exportjob.Profile[struct{}]{
					Queue: "exports", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
					Validate: func(struct{}) bool { return true },
				},
				Snapshot: func(ctx context.Context, _ exportjob.Actor, _ struct{}, dst io.Writer) (time.Time, error) {
					close(active)
					select {
					case <-ctx.Done():
						return time.Time{}, ctx.Err()
					case <-release:
					}
					var at time.Time
					if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&at); err != nil {
						return time.Time{}, err
					}
					_, err := io.WriteString(dst, "hours\n8\n")
					return at, err
				},
				LockPermission: func(context.Context, pgx.Tx, exportjob.Actor, struct{}) (bool, error) { return true, nil },
			}
			r := jobs.NewRegistry()
			if order == "mail_first" {
				check(t, registerMail(r, pool))
				check(t, reports.Register(r))
			} else {
				check(t, reports.Register(r))
				check(t, registerMail(r, pool))
			}
			check(t, r.Validate())
			queueReportAndReceipt(t, db)
			_, err := db.Exec(ctx, "REVOKE UPDATE(status) ON app.mail_deliveries FROM reports_worker")
			check(t, err)
			if err := jobs.Run(ctx, pool, r); !errors.Is(err, jobs.ErrAccess) {
				t.Fatalf("missing mail grant: %v", err)
			}
			_, err = db.Exec(ctx, "GRANT UPDATE(status) ON app.mail_deliveries TO reports_worker")
			check(t, err)
			run, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			var runErr error
			go func() {
				defer close(done)
				runErr = jobs.Run(run, pool, r)
			}()
			defer func() {
				stop()
				<-done
				if runErr != nil {
					t.Errorf("worker stopped: %v", runErr)
				}
			}()
			pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond, `SELECT EXISTS (
				SELECT FROM app.mail_deliveries JOIN app.river_job ON id=river_job_id WHERE status='sent' AND state='completed')`)
			if got := sink.Messages(); len(got) != 1 || !strings.Contains(got[0], "lead@example.test") {
				t.Fatal("expected one report receipt at local SMTP server")
			}
			_, err = db.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE kind='generate_export' AND state='scheduled'")
			check(t, err)
			select {
			case <-active:
			case <-done:
				t.Fatal("worker exited before snapshot")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stop()
			select {
			case <-done:
				t.Fatal("abandoned an active export during drain")
			case <-time.After(6250 * time.Millisecond):
				close(release)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertDiagnostic(t, db, `SELECT status='succeeded' AND result_bytes=convert_to(E'hours\n8\n','UTF8')
				AND state='completed' AND attempt=1 FROM app.export_runs JOIN app.river_job ON id=river_job_id`)
		})
	}
	t.Run("superseded", func(t *testing.T) { testSupersededReport(t, db, pool) })
	t.Run("exhausted", func(t *testing.T) { testExhaustedReport(t, db, pool) })
}

func reportMail(t *testing.T) (jobs.Registration, *smtptest.Server) {
	t.Helper()
	sink := smtptest.Start(t, smtptest.STARTTLS, "")
	mail := smtpworker.Local{
		CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
			return postgres.CheckAccess(ctx, pool, "SELECT has_table_privilege('app.export_runs', 'SELECT')")
		},
		PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Ready("lead@example.test", mailtemplate.Rendered{
				Subject: "Report accepted", Text: "Queued", HTML: "<p>Queued</p>",
			}), nil
		},
	}
	register, err := mail.PrepareRegistration(smtpworker.Config{
		MaxWorkers: 1,
		SMTP:       smtp.Config{Host: "127.0.0.1", Port: sink.Port, CAFile: sink.CAFile, From: "reports@example.test"},
	})
	check(t, err)
	return register, sink
}

func queueReportAndReceipt(t *testing.T, db *pgx.Conn) {
	t.Helper()
	_, err := db.Exec(t.Context(), `TRUNCATE app.river_job, app.export_runs, app.mail_deliveries;
		WITH job AS (INSERT INTO app.river_job(kind,queue,args,max_attempts,state,scheduled_at)
			VALUES ('generate_export','exports',jsonb_build_object('export_id',gen_random_uuid()),1,'scheduled',now()+interval '1 hour') RETURNING id,args)
		INSERT INTO app.export_runs(export_id,tenant_id,user_id,intent_version,input,river_job_id)
			SELECT (args->>'export_id')::uuid,gen_random_uuid(),gen_random_uuid(),1,'{"filter":{},"lifetime_us":3600000000}',id FROM job;
		INSERT INTO app.mail_deliveries(delivery_id,delivery_key,source_kind,source_id,template_name,template_version,send_by)
			SELECT gen_random_uuid(),'receipt','report',export_id,'receipt',1,now()+interval '1 hour' FROM app.export_runs;
		INSERT INTO app.river_job(kind,queue,args,max_attempts)
			SELECT 'mail_send_v1','mail',jsonb_build_object('delivery_id',delivery_id),1 FROM app.mail_deliveries`)
	check(t, err)
}
