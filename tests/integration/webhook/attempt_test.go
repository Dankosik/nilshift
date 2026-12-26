//go:build integration

package webhook_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/tests/fixtures/pgtest"
)

func (db database) attempts(t *testing.T) {
	db.exec(t, `CREATE TABLE app.effects (id uuid PRIMARY KEY);
        GRANT INSERT ON app.effects TO hooks_worker;
        CREATE FUNCTION app.corrupt_completion() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_ARGV[0]='wrong_id' THEN NEW.id:=-NEW.id; RETURN NEW; END IF;
            RETURN NULL;
        END $$`)

	for _, scenario := range []string{"applied_first", "conflict_first", "superseded", "stale_time", "stale_error", "wrong_state", "wrong_id"} {
		t.Run(scenario, func(t *testing.T) {
			db.reset(t)
			db.exec(t, `TRUNCATE app.effects; DROP TRIGGER IF EXISTS corrupt_completion ON app.river_job`)
			if scenario == "wrong_id" || scenario == "wrong_state" {
				db.exec(t, `CREATE TRIGGER corrupt_completion BEFORE UPDATE ON app.river_job FOR EACH ROW
                    WHEN (NEW.state='completed') EXECUTE FUNCTION app.corrupt_completion('`+scenario+`')`)
			}

			s := mounted(t, db.app, "acct_a")
			expect(t, s, request(t.Context(), s, body), 200, "")
			loaded := make(chan ingest.Receipt, 1)
			proceed := make(chan struct{})
			written := make(chan struct{}, 1)
			commit := make(chan struct{})
			result := make(chan error, 1)
			reg := jobs.NewRegistry()
			jobs.Register(reg, ingest.Queue, 1, river.WorkFunc(func(ctx context.Context, job *river.Job[ingest.Args]) error {
				process := func() error {
					r, err := ingest.LoadForAttempt(ctx, db.worker, job)
					if err != nil {
						return err
					}
					loaded <- r
					select {
					case <-proceed:
					case <-ctx.Done():
						return ctx.Err()
					}
					if scenario == "stale_error" {
						return errors.New("late_failure")
					}
					return postgres.Transact(ctx, db.worker, func(tx pgx.Tx) error {
						err := ingest.CompleteTx(ctx, tx, job, func() (ingest.Decision, error) {
							_, err := tx.Exec(ctx, "INSERT INTO app.effects (id) VALUES ($1)", r.ID)
							return ingest.Completed("applied", r.ID), err
						})
						if err != nil {
							return err
						}
						written <- struct{}{}
						select {
						case <-commit:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				}
				err := process()
				result <- err
				return err
			}))

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			done := make(chan error, 1)
			go func() { done <- jobs.Run(ctx, db.worker, reg) }()
			defer func() {
				cancel()
				check(t, <-done)
				if !t.Failed() {
					db.assertAttempt(t, scenario)
				}
			}()
			select {
			case r := <-loaded:
				if r.EventID != "evt_probe" || r.Version != 1 || !strings.Contains(string(r.Projection), "pi_123") {
					t.Fatal("missing verified identity")
				}
			case err := <-result:
				t.Fatalf("loading receipt: %v", err)
			case <-ctx.Done():
				t.Fatal("no worker started")
			}

			conflict := request(ctx, s, strings.Replace(body, "pi_123", changed, 1))
			switch scenario {
			case "conflict_first":
				expect(t, s, conflict, 200, "")
			case "stale_time":
				db.exec(t, `UPDATE app.river_job SET attempted_at=attempted_at+interval '1 second'`)
			case "stale_error":
				db.exec(t, `UPDATE app.river_job SET attempt=attempt+1`)
			case "superseded":
				db.exec(t, `WITH replacement AS (
                    INSERT INTO app.river_job (kind,queue,args,max_attempts,state,attempt,attempted_at)
                    SELECT kind,queue,args,max_attempts,'running',1,now() FROM app.river_job
                    RETURNING id)
                    UPDATE app.webhook_events SET river_job_id=replacement.id FROM replacement`)
			}
			close(proceed)
			if scenario == "applied_first" {
				select {
				case <-written:
				case err := <-result:
					t.Fatalf("completion: %v", err)
				case <-ctx.Done():
					t.Fatal("no effect")
				}
				db.assert(t, `SELECT state='pending' AND NOT EXISTS (SELECT FROM app.effects) AND
                    (SELECT state='running' FROM app.river_job) FROM app.webhook_events`)
				late := deliver(s, conflict, 200)
				pgtest.AwaitSQL(t, db.admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS (
                    SELECT FROM pg_stat_activity WHERE usename='hooks_app' AND wait_event_type='Lock')`)
				close(commit)
				check(t, <-late)
			} else {
				close(commit)
			}
			select {
			case err := <-result:
				if (err == nil) != (scenario == "applied_first") {
					t.Fatalf("unexpected result: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("no worker result")
			}
		})
	}
}

func (db database) assertAttempt(t *testing.T, scenario string) {
	t.Helper()
	switch scenario {
	case "applied_first":
		db.assert(t, `SELECT e.state='completed' AND e.outcome='applied' AND e.reference=e.id::text
                AND j.state='completed' AND NOT (j.metadata ? 'webhook_attempt') AND c.resolved_at IS NULL
                FROM app.webhook_events e JOIN app.river_job j ON e.river_job_id=j.id JOIN app.effects a ON e.id=a.id
                JOIN app.webhook_conflicts c ON e.id=c.receipt_id`)
	case "conflict_first":
		db.assert(t, `SELECT state='blocked' AND NOT EXISTS(SELECT FROM app.effects) FROM app.webhook_events`)
	case "wrong_id", "wrong_state":
		db.assert(t, `SELECT e.state='pending' AND j.state IN ('available','retryable','scheduled') AND NOT EXISTS(SELECT FROM app.effects)
                FROM app.webhook_events e JOIN app.river_job j ON e.river_job_id=j.id`)
	default:
		db.assert(t, `SELECT e.state='pending' AND j.state='running' AND coalesce(cardinality(j.errors),0)=0
                AND NOT EXISTS(SELECT FROM app.effects)
                FROM app.webhook_events e JOIN app.river_job j ON e.river_job_id=j.id`)
	}
}

func TestAttemptDecisions(t *testing.T) {
	db := setup(t)
	db.exec(t, `CREATE TABLE app.allowed_attempt_effects (id uuid PRIMARY KEY);
        CREATE TABLE app.attempt_effects (id uuid PRIMARY KEY REFERENCES app.allowed_attempt_effects(id) DEFERRABLE INITIALLY DEFERRED);
        GRANT INSERT ON app.attempt_effects TO hooks_worker`)
	writeFailure := errors.New("effect failed")
	cases := []struct {
		name         string
		decision     ingest.Decision
		applyErr     error
		wantErr      error
		wantReason   string
		rejectCommit bool
		completeTx   bool
		wantEffect   bool
	}{
		{name: "retry_after_commit", decision: ingest.RetryAfterCommit(ingest.ErrAttempt), wantErr: ingest.ErrAttempt, wantReason: "webhook_attempt_inactive", wantEffect: true},
		{name: "callback_failure", decision: ingest.RetryAfterCommit(ingest.ErrAttempt), applyErr: writeFailure, wantErr: writeFailure, wantReason: "job_failed"},
		{name: "commit_failure", decision: ingest.RetryAfterCommit(ingest.ErrAttempt), wantErr: postgres.ErrCommitUnknown, wantReason: "job_commit_unknown", rejectCommit: true},
		{name: "complete_tx_rejects_retry", decision: ingest.RetryAfterCommit(ingest.ErrAttempt), wantReason: "job_failed", completeTx: true},
		{name: "empty_decision", wantReason: "job_failed"},
		{name: "empty_completion", decision: ingest.Completed("", ""), wantReason: "job_failed"},
		{name: "empty_block", decision: ingest.Blocked("", ""), wantReason: "job_failed"},
		{name: "empty_retry", decision: ingest.RetryAfterCommit(nil), wantReason: "job_failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db.reset(t)
			db.exec(t, "TRUNCATE app.attempt_effects, app.allowed_attempt_effects")
			s := mounted(t, db.app, "acct_a")
			expect(t, s, request(t.Context(), s, body), 200, "")
			db.exec(t, "UPDATE app.river_job SET max_attempts=1")
			if !tc.rejectCommit {
				db.exec(t, "INSERT INTO app.allowed_attempt_effects SELECT id FROM app.webhook_events")
			}
			result := make(chan error, 1)
			stop := db.run(t, func(ctx context.Context, job *river.Job[ingest.Args]) error {
				receipt, err := ingest.LoadForAttempt(ctx, db.worker, job)
				if err != nil {
					return err
				}
				apply := func(tx pgx.Tx) (ingest.Decision, error) {
					if _, err := tx.Exec(ctx, "INSERT INTO app.attempt_effects VALUES ($1)", receipt.ID); err != nil {
						return ingest.Decision{}, err
					}
					return tc.decision, tc.applyErr
				}
				if tc.completeTx {
					err = postgres.Transact(ctx, db.worker, func(tx pgx.Tx) error {
						return ingest.CompleteTx(ctx, tx, job, func() (ingest.Decision, error) { return apply(tx) })
					})
				} else {
					err = ingest.RunAttempt(ctx, db.worker, job, apply)
				}
				result <- err
				return err
			})
			select {
			case err := <-result:
				if err == nil || tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
					t.Fatalf("attempt error = %v, want %v", err, tc.wantErr)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("attempt did not finish")
			}
			pgtest.AwaitSQL(t, db.admin, 10*time.Second, 20*time.Millisecond, `SELECT j.state='discarded' AND j.attempt=1
                AND j.errors[1]->>'error'=$1 FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`, tc.wantReason)
			stop()
			db.assert(t, `SELECT state='pending' AND outcome IS NULL AND blocked_reason IS NULL
                AND reference IS NULL AND completed_at IS NULL
                AND (EXISTS (SELECT FROM app.attempt_effects WHERE id=e.id))=$1 FROM app.webhook_events e`, tc.wantEffect)
		})
	}
}
