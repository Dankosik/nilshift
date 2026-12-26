//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestPollingWorkerRollout(t *testing.T) {
	dir := t.TempDir()
	original, err := filepath.Abs("../worker/demo_gateway.go")
	check(t, err)
	provider, err := filepath.Abs("testdata/rolling_gateway.go.txt")
	check(t, err)
	overlay := filepath.Join(dir, "overlay.json")
	data, err := json.Marshal(map[string]map[string]string{"Replace": {original: provider}})
	check(t, err)
	check(t, os.WriteFile(overlay, data, 0o600))
	for _, tc := range []struct {
		name, cmd    string
		plan         migrate.Options
		publications int
	}{
		{"local", "../cmd", payments.LocalMigrations(), 0},
		{"events", "../events/cmd", payments.EventsMigrations(), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			work := t.TempDir()
			build := func(target string) string {
				t.Helper()
				bin := filepath.Join(work, target)
				runInDir(t, ".", "go", "build", "-overlay", overlay, "-o", bin, tc.cmd+"/"+target)
				return bin
			}
			bridge := build("worker-bridge")
			current := build("worker")
			cluster := pgtest.Start(t)
			cluster.Prepare(t, "payments", "app,worker")
			plan := tc.plan
			plan.Config = cluster.Config("payments_migrator")
			_, err := migrate.Run(ctx, plan)
			check(t, err)
			db := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
			app := openPool(t, "payments", cluster.Config("payments_app"))
			client, err := enqueue.NewInserter()
			check(t, err)
			cfg := filepath.Join(work, "worker.yaml")
			raw, err := json.Marshal(map[string]any{"Postgres": cluster.Config("payments_worker"), "MaxWorkers": 1})
			check(t, err)
			check(t, os.WriteFile(cfg, raw, 0o600))
			start := func(bin string) (*probe.Process, io.Writer) {
				t.Helper()
				r, w, err := os.Pipe()
				check(t, err)
				t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
				return probe.StartProcess(t, probe.ProcessConfig{Dir: work, Env: cleanPGEnv(os.Environ()), Stdin: r, WaitDelay: 10 * time.Second}, bin, "-f", cfg), w
			}
			submit := func(token string) string {
				t.Helper()
				id := uuid.NewV7().String()
				check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
					_, err := payenqueue.StartTx(ctx, tx, client, payenqueue.Spec{
						PaymentID: id, TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
						ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), AmountMinor: 100, Currency: "USD",
						PaymentToken: token, PayBy: time.Now().Add(time.Hour),
					})
					return err
				}))
				return id
			}
			await := func(p *probe.Process, id, condition string) {
				t.Helper()
				pgtest.AwaitSQLWhileRunning(t, db, p, 20*time.Second, 25*time.Millisecond, `SELECT EXISTS(
     SELECT FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id
     WHERE p.payment_id=$1 AND p.dispatch_count=1 AND `+condition+")", id)
			}
			wake := func(id string) {
				t.Helper()
				_, err := db.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now()
     WHERE id=(SELECT river_job_id FROM app.payments WHERE payment_id=$1)`, id)
				check(t, err)
			}
			old, release := start(bridge)
			held := submit("hold")
			await(old, held, "p.status='uncertain' AND j.state='running'")
			next, resume := start(current)
			fresh := submit("new")
			await(next, fresh, `p.status='processing' AND p.poll_until < p.pay_by AND j.state='scheduled'`)
			_, err = release.Write([]byte{1})
			check(t, err)
			await(old, held, `p.status='processing' AND p.poll_until=p.pay_by AND j.state='scheduled'`)
			check(t, old.Stop())
			wake(held)
			await(next, held, `p.poll_until=p.pay_by AND p.inquiry_count=1 AND j.state='scheduled'`)

			rollingBack := submit("hold")
			await(next, rollingBack, "p.status='uncertain' AND j.state='running'")
			rollback, _ := start(bridge)
			var until time.Time
			check(t, db.QueryRow(ctx, `UPDATE app.payments SET pay_by=now()-interval '1 minute'
    WHERE payment_id=$1 RETURNING poll_until`, fresh).Scan(&until))
			wake(fresh)
			await(rollback, fresh, `p.inquiry_count=1 AND j.state='scheduled' AND p.last_error_code IS NULL`)
			_, err = resume.Write([]byte{1})
			check(t, err)
			await(next, rollingBack, `p.poll_until < p.pay_by AND j.state='scheduled'`)
			check(t, next.Stop())
			check(t, os.WriteFile(filepath.Join(work, fresh+".settled"), nil, 0o600))
			wake(fresh)
			await(rollback, fresh, `p.status='succeeded' AND j.state='completed'`)
			check(t, rollback.Stop())
			var settled bool
			check(t, db.QueryRow(ctx, `SELECT p.poll_until=$2 AND p.inquiry_count=2 AND p.dispatch_count=1
    AND f.provider_charge_id='chg_'||p.payment_id::text
    AND (SELECT count(*) FROM app.river_job WHERE kind='publish_event_v1')=$3
    FROM app.payments p JOIN app.payment_facts f ON f.event_id=p.outcome_event_id WHERE p.payment_id=$1`,
				fresh, until, tc.publications).Scan(&settled))
			if !settled {
				t.Fatal("rollback changed the payment deadline, charge, or settlement effect")
			}
		})
	}
}
