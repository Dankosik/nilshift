package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

// PruneCommand implements an operator CLI for previewing and executing bounded
// batch deletion of retained completed jobs in one [CompletedScope] using a
// dedicated job-cleanup database pool.
type PruneCommand struct {
	Owner string
	Scope CompletedScope
}

type pruneConfig struct {
	Postgres                   postgres.Config `yaml:"Postgres"`
	ApprovedFinalizationCutoff string          `yaml:"ApprovedFinalizationCutoff"`
	TimeoutMillis              int32           `yaml:"TimeoutMillis"`
	BatchSize                  int             `yaml:"BatchSize"`
}

func (cfg pruneConfig) approvedCutoff() (time.Time, error) {
	cutoff, err := time.Parse(time.RFC3339, cfg.ApprovedFinalizationCutoff)
	if err != nil {
		return time.Time{}, ErrPruneConfig
	}
	return pruneCutoff(cutoff)
}

type prunePlan struct {
	execute   bool
	postgres  postgres.Config
	timeout   time.Duration
	cutoff    time.Time
	batchSize int
}

// Main runs [PruneCommand.Run] via [service.Main], logging redacted failure
// reasons and exiting non-zero on error.
func (c PruneCommand) Main() {
	service.Main(func(ctx context.Context, args []string, _ io.Writer) int {
		return c.execute(ctx, args)
	})
}

func (c PruneCommand) execute(ctx context.Context, args []string) int {
	if err := c.Run(ctx, args); err != nil {
		log := slog.Default()
		if detail, ok := configerr.Details(err); ok && detail.Reason != "" {
			log = log.With("component", detail.Component, "field", detail.Field, "cause", detail.Reason)
		}
		log.ErrorContext(ctx, "job cleanup", "reason", pruneReason(err))
		return 1
	}
	return 0
}

func pruneReason(err error) string {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		return "job_prune_commit_unknown"
	case errors.Is(err, ErrPruneConfig), errors.Is(err, postgres.ErrConfig):
		return "job_prune_invalid"
	case errors.Is(err, ErrAccess):
		return "job_prune_access_denied"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return "job_prune_interrupted"
	default:
		return "job_prune_failed"
	}
}

// Run parses the subcommand ("preview" or "execute") and strict YAML cleanup
// configuration from args, opens a job-cleanup pool, runs [PreviewCompleted]
// or [PruneCompleted] within TimeoutMillis, logs structured counts, and closes
// the pool on exit.
func (c PruneCommand) Run(ctx context.Context, args []string) (err error) {
	plan, err := c.parsePlan(ctx, args)
	if err != nil {
		return err
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, plan.timeout)
	defer cancel()
	pool, err := postgres.NewJobCleanupPool(ctx, c.Owner, plan.postgres)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		err = errors.Join(err, postgres.ClosePool(closeCtx, pool))
	}()

	log := slog.Default().With("database", c.Owner, "queue", c.Scope.Queue, "kind", c.Scope.Kind, "cutoff", plan.cutoff.UTC())
	if plan.execute {
		return c.runExecute(ctx, pool, log, start, plan)
	}
	return c.runPreview(ctx, pool, log, start, plan.cutoff)
}

func (c PruneCommand) parsePlan(ctx context.Context, args []string) (prunePlan, error) {
	if len(args) == 0 || !worker.ValidIdentity(c.Owner, c.Owner+"-cleanup") {
		return prunePlan{}, ErrPruneConfig
	}
	var execute bool
	switch args[0] {
	case "execute":
		execute = true
	case "preview":
	default:
		return prunePlan{}, ErrPruneConfig
	}
	if err := c.Scope.validateScope(); err != nil {
		return prunePlan{}, err
	}
	cfg, err := service.LoadConfig[pruneConfig](ctx, "", args[1:])
	if err != nil {
		if errors.Is(err, configerr.ErrInvalid) {
			return prunePlan{}, fmt.Errorf("%w: %w", ErrPruneConfig, err)
		}
		return prunePlan{}, err
	}
	if cfg.TimeoutMillis <= 0 {
		return prunePlan{}, ErrPruneConfig
	}
	cutoff, err := cfg.approvedCutoff()
	if err != nil {
		return prunePlan{}, err
	}
	if execute {
		if err := validatePruneBatchSize(cfg.BatchSize); err != nil {
			return prunePlan{}, err
		}
	}
	return prunePlan{
		execute:   execute,
		postgres:  cfg.Postgres,
		timeout:   time.Duration(cfg.TimeoutMillis) * time.Millisecond,
		cutoff:    cutoff,
		batchSize: cfg.BatchSize,
	}, nil
}

func (c PruneCommand) runExecute(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger, start time.Time, plan prunePlan) error {
	count, err := PruneCompleted(ctx, pool, c.Scope, plan.cutoff, plan.batchSize)
	if err != nil {
		return err
	}
	log.InfoContext(ctx, "job cleanup",
		"deleted_count", count,
		"last_success_at", time.Now().UTC(),
		"duration_seconds", time.Since(start).Seconds(),
	)
	return nil
}

func (c PruneCommand) runPreview(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger, start time.Time, cutoff time.Time) error {
	preview, err := PreviewCompleted(ctx, pool, c.Scope, cutoff)
	if err != nil {
		return err
	}
	if preview.OldestEligibleSeconds != nil {
		log = log.With("oldest_eligible_seconds", *preview.OldestEligibleSeconds)
	}
	log.InfoContext(ctx, "job cleanup preview",
		"eligible_count", preview.EligibleCount,
		"held_count", preview.NonCompletedCount,
		"not_due_count", preview.NotDueCount,
		"duration_seconds", time.Since(start).Seconds(),
	)
	return nil
}
