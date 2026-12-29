package exportworker_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

type otherArgs struct{}

func (otherArgs) Kind() string { return "other_work" }

func validProfile() exportjob.Profile[string] {
	return exportjob.Profile[string]{
		Queue:          "statements",
		IntentVersion:  1,
		MaxResultBytes: 1024,
		ResultTTL:      time.Hour,
		Validate:       func(s string) bool { return s != "" },
	}
}

func assertRegistryPassed(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, jobs.ErrRegistry) || errors.Is(err, jobs.ErrUnknownKind) ||
		jobs.StartupReason(err) != "job_startup_failed" {
		t.Fatalf("Run = %v (reason=%q), want startup failure after registry validation", err, jobs.StartupReason(err))
	}
}

func TestWorkersRegisterAndMaintain(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	profile := validProfile()
	snapshot := func(context.Context, exportjob.Actor, string, io.Writer) (time.Time, error) {
		return time.Now(), nil
	}
	allow := func(context.Context, pgx.Tx, exportjob.Actor, string) (bool, error) {
		return true, nil
	}
	base := exportworker.Workers[string]{
		Pool:           pool,
		Profile:        profile,
		Snapshot:       snapshot,
		LockPermission: allow,
	}

	if err := base.Register(nil); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil registry = %v, want %v", err, jobs.ErrRegistry)
	}
	if exportworker.PostgresSnapshot[string](nil, func(context.Context, pgx.Tx, exportjob.Actor, string, io.Writer) error { return nil }) != nil {
		t.Fatal("PostgresSnapshot accepted nil pool")
	}
	if exportworker.PostgresSnapshot[string](pool, nil) != nil {
		t.Fatal("PostgresSnapshot accepted nil writer")
	}
	if exportworker.CSV[string](nil) != nil {
		t.Fatal("CSV accepted nil writer")
	}

	for _, tc := range []struct {
		name   string
		mutate func(*exportworker.Workers[string])
	}{
		{"nil_pool", func(w *exportworker.Workers[string]) { w.Pool = nil }},
		{"invalid_profile", func(w *exportworker.Workers[string]) { w.Profile = exportjob.Profile[string]{} }},
		{"missing_intent_version", func(w *exportworker.Workers[string]) { w.Profile.IntentVersion = 0 }},
		{"missing_result_limit", func(w *exportworker.Workers[string]) { w.Profile.MaxResultBytes = 0 }},
		{"nil_snapshot", func(w *exportworker.Workers[string]) { w.Snapshot = nil }},
		{"nil_postgres_snapshot", func(w *exportworker.Workers[string]) {
			w.Snapshot = exportworker.PostgresSnapshot[string](pool, exportworker.CSV[string](nil))
		}},
		{"nil_lock_permission", func(w *exportworker.Workers[string]) { w.LockPermission = nil }},
		{"negative_concurrency", func(w *exportworker.Workers[string]) { w.Concurrency = -1 }},
		{"negative_batch_size", func(w *exportworker.Workers[string]) { w.BatchSize = -1 }},
		{"subsecond_every", func(w *exportworker.Workers[string]) { w.Every = 500 * time.Millisecond }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := base
			tc.mutate(&w)
			if err := w.Register(jobs.NewRegistry()); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Register = %v, want %v", err, jobs.ErrRegistry)
			}
		})
	}

	t.Run("zero_defaults_pass_validation", func(t *testing.T) {
		r := jobs.NewRegistry()
		if err := base.Register(r); err != nil {
			t.Fatalf("Register = %v", err)
		}
		assertRegistryPassed(t, jobs.Run(t.Context(), pool, r))
	})

	t.Run("reserve_for_commit_confirmation", func(t *testing.T) {
		r := jobs.NewRegistry()
		if err := base.Register(r); err != nil {
			t.Fatal(err)
		}
		r.SetStopBudget(time.Second, 1100*time.Millisecond)
		if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("short confirmation reserve: %v", err)
		}
	})

	t.Run("maintain_on_other_leader", func(t *testing.T) {
		other := jobs.NewRegistry()
		jobs.Register(other, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		exportworker.Workers[string]{Profile: profile}.Maintain(other)
		assertRegistryPassed(t, jobs.Run(t.Context(), pool, other))

		malformed := jobs.NewRegistry()
		jobs.Register(malformed, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		badQueue := profile
		badQueue.Queue = "reports.daily"
		exportworker.Workers[string]{Profile: badQueue}.Maintain(malformed)
		if err := malformed.Validate(); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("malformed maintenance queue: %v", err)
		}

		wrongGen := jobs.NewRegistry()
		jobs.Register(wrongGen, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		jobs.DeclareKind[exportjob.GenerateArgs](wrongGen, "other_queue")
		exportworker.Workers[string]{Profile: profile}.Maintain(wrongGen)
		if err := jobs.Run(t.Context(), pool, wrongGen); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("conflicting GenerateArgs queue = %v, want %v", err, jobs.ErrRegistry)
		}

		wrongRec := jobs.NewRegistry()
		jobs.Register(wrongRec, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		jobs.DeclareKind[exportjob.ReconcileArgs](wrongRec, "other_queue")
		exportworker.Workers[string]{Profile: profile}.Maintain(wrongRec)
		if err := jobs.Run(t.Context(), pool, wrongRec); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("conflicting ReconcileArgs queue = %v, want %v", err, jobs.ErrRegistry)
		}

		badEvery := jobs.NewRegistry()
		jobs.Register(badEvery, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		exportworker.Workers[string]{Profile: profile, Every: 500 * time.Millisecond}.Maintain(badEvery)
		if err := jobs.Run(t.Context(), pool, badEvery); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("subsecond Maintain = %v, want %v", err, jobs.ErrRegistry)
		}

		emptyQueue := jobs.NewRegistry()
		jobs.Register(emptyQueue, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		exportworker.Workers[string]{}.Maintain(emptyQueue)
		if err := jobs.Run(t.Context(), pool, emptyQueue); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("empty queue Maintain = %v, want %v", err, jobs.ErrRegistry)
		}

		negativeEvery := jobs.NewRegistry()
		jobs.Register(negativeEvery, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		exportworker.Workers[string]{Profile: profile, Every: -time.Second}.Maintain(negativeEvery)
		if err := jobs.Run(t.Context(), pool, negativeEvery); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("negative Maintain = %v, want %v", err, jobs.ErrRegistry)
		}
	})
}

func TestWorkersFailClosedOnInvalidConfig(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	profile := validProfile()
	snapshot := func(context.Context, exportjob.Actor, string, io.Writer) (time.Time, error) {
		return time.Now(), nil
	}
	allow := func(context.Context, pgx.Tx, exportjob.Actor, string) (bool, error) {
		return true, nil
	}
	valid := exportworker.Workers[string]{
		Pool:           pool,
		Profile:        profile,
		Snapshot:       snapshot,
		LockPermission: allow,
	}

	for _, tc := range []struct {
		name string
		w    exportworker.Workers[string]
	}{
		{"nil_pool", exportworker.Workers[string]{Profile: profile}},
		{"missing_profile", exportworker.Workers[string]{Pool: pool}},
		{"negative_batch_size", exportworker.Workers[string]{Pool: pool, Profile: profile, BatchSize: -1}},
	} {
		t.Run("reconcile_"+tc.name, func(t *testing.T) {
			if err := tc.w.Reconcile(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("Reconcile = %v, want %v", err, postgres.ErrTarget)
			}
		})
	}

	job := &river.Job[exportjob.GenerateArgs]{Args: exportjob.GenerateArgs{ExportID: "019a0000-0000-7000-8000-000000000001"}}
	target := exportworker.ExhaustedAttempt{
		Owner:    exportjob.Actor{TenantID: "019a0000-0000-7000-8000-000000000002", UserID: "019a0000-0000-7000-8000-000000000003"},
		ExportID: job.Args.ExportID, JobID: 1, Attempt: 1,
	}
	if err := valid.RetryExhausted(t.Context(), target, nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing snapshot approval: %v", err)
	}
	approve := func(context.Context, pgx.Tx, string) error { return nil }
	for _, incomplete := range []exportworker.ExhaustedAttempt{
		{Owner: target.Owner, ExportID: target.ExportID, JobID: target.JobID},
		{Owner: target.Owner, ExportID: target.ExportID, Attempt: target.Attempt},
	} {
		if err := valid.RetryExhausted(t.Context(), incomplete, approve); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("missing job or attempt: %v", err)
		}
	}
	noAccess := valid
	noAccess.LockPermission = nil
	if err := noAccess.RetryExhausted(t.Context(), target, approve); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing permission check: %v", err)
	}
	for _, tc := range []struct {
		name string
		w    exportworker.Workers[string]
		job  *river.Job[exportjob.GenerateArgs]
	}{
		{"nil_pool", exportworker.Workers[string]{Profile: profile, Snapshot: snapshot, LockPermission: allow}, job},
		{"missing_profile", exportworker.Workers[string]{Pool: pool, Snapshot: snapshot, LockPermission: allow}, job},
		{"nil_snapshot", exportworker.Workers[string]{Pool: pool, Profile: profile, LockPermission: allow}, job},
		{"nil_lock_permission", exportworker.Workers[string]{Pool: pool, Profile: profile, Snapshot: snapshot}, job},
		{"nil_job", valid, nil},
		{"nil_job_row", valid, job},
	} {
		t.Run("generate_"+tc.name, func(t *testing.T) {
			if err := tc.w.Generate(t.Context(), tc.job); !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("Generate = %v, want %v", err, postgres.ErrTarget)
			}
		})
	}
}
