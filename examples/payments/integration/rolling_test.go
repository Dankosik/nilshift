//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs/enqueue"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestPollingWorkerRollout(t *testing.T) {
	provider, err := filepath.Abs("testdata/rolling_gateway.go.txt")
	check(t, err)
	root, err := filepath.Abs("..")
	check(t, err)
	for _, tc := range []struct {
		name, cmd    string
		publications int
	}{
		{"local", "cmd", 0},
		{"events", "events/cmd", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			work := t.TempDir()
			build := func(source, target string) string {
				t.Helper()
				dir := t.TempDir()
				bin := filepath.Join(dir, target)
				if source == root {
					runInDir(t, source, "go", "build", "-mod=readonly", "-o", bin, "./integration/testdata/rolling.go")
					return bin
				}
				original := filepath.Join(source, "worker", "demo_gateway.go")
				overlay := filepath.Join(dir, "overlay.json")
				data, err := json.Marshal(map[string]map[string]string{"Replace": {original: provider}})
				check(t, err)
				check(t, os.WriteFile(overlay, data, 0o600))
				runInDir(t, source, "go", "build", "-mod=readonly", "-overlay", overlay, "-o", bin, "./"+tc.cmd+"/"+target)
				return bin
			}
			bridge := build(root, "bridge-worker")
			current := build(root, "worker")
			previous := os.Getenv("PAYMENTS_PREVIOUS_ROOT")
			cluster := pgtest.Start(t)
			cluster.Prepare(t, "payments", "app,worker")
			migrator := cluster.Migration(t, filepath.Join(root, filepath.Dir(tc.cmd)), "payments")
			initial := migrator
			var legacy string
			if previous != "" {
				legacy = build(previous, "worker")
				initial = cluster.Migration(t, filepath.Join(previous, filepath.Dir(tc.cmd)), "payments")
			}
			if out, err := initial.CombinedOutput(); err != nil {
				t.Fatalf("initial migration: %v: %s", err, out)
			}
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
				args := []string{"-f", cfg}
				if bin != legacy {
					args = append([]string{tc.name + "/" + filepath.Base(bin)}, args...)
				}
				return probe.StartProcess(t, probe.ProcessConfig{Dir: work, Env: cleanPGEnv(os.Environ()), Stdin: r, WaitDelay: 10 * time.Second}, bin, args...), w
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
			var predecessor *probe.Process
			var unblock io.Writer
			var pending string
			if legacy != "" {
				predecessor, unblock = start(legacy)
				pending = submit("hold")
				await(predecessor, pending, "p.status='uncertain' AND j.state='running'")
				if out, err := migrator.CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != fmt.Sprintf("applied=%d", 3+tc.publications) {
					t.Fatalf("polling expansion: %v: %s", err, out)
				}
			}
			intermediate, release := start(bridge)
			if predecessor != nil {
				compatible := submit("compatible")
				await(intermediate, compatible, "p.poll_until=p.pay_by AND j.state='scheduled'")
				_, err = unblock.Write([]byte{1})
				check(t, err)
				await(predecessor, pending, "p.status='processing' AND p.poll_until IS NULL AND j.state='scheduled'")
				check(t, predecessor.Stop())
				wake(pending)
				await(intermediate, pending, "p.inquiry_count=1 AND p.poll_until=p.pay_by AND j.state='scheduled'")
			}
			held := submit("hold")
			await(intermediate, held, "p.status='uncertain' AND j.state='running'")
			next, resume := start(current)
			fresh := submit("new")
			await(next, fresh, `p.status='processing' AND p.payment_token IS NULL AND p.poll_until < p.pay_by AND j.state='scheduled'`)
			_, err = release.Write([]byte{1})
			check(t, err)
			await(intermediate, held, `p.status='processing' AND p.payment_token IS NULL AND p.poll_until=p.pay_by AND j.state='scheduled'`)
			check(t, intermediate.Stop())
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

			_, err = db.Exec(ctx, "UPDATE app.payments SET poll_until=now() WHERE payment_id=$1", rollingBack)
			check(t, err)
			wake(rollingBack)
			await(rollback, rollingBack, "p.inquiry_count=0 AND j.state='completed'")
			var reviewID int64
			check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
				inserted, err := client.InsertTx(ctx, tx, payenqueue.ReconcileArgs{}, nil)
				if err == nil {
					reviewID = inserted.Job.ID
				}
				return err
			}))
			pgtest.AwaitSQLWhileRunning(t, db, rollback, 20*time.Second, 25*time.Millisecond,
				"SELECT state='completed' FROM app.river_job WHERE id=$1", reviewID)
			await(rollback, rollingBack, "p.last_error_code='payment_review' AND p.inquiry_count=1 AND p.poll_until<=now() AND p.outcome_event_id IS NULL")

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
