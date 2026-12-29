package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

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

func (c PruneCommand) Run(ctx context.Context, args []string) (err error) {
	if len(args) == 0 || (args[0] != "preview" && args[0] != "execute") || !worker.ValidIdentity(c.Owner, c.Owner+"-cleanup") {
		return ErrPruneConfig
	}
	if err := c.Scope.validateScope(); err != nil {
		return err
	}
	cfg, err := service.LoadConfig[pruneConfig](ctx, c.Owner+"-cleanup", "", args[1:])
	if err != nil {
		if errors.Is(err, configerr.ErrInvalid) {
			return fmt.Errorf("%w: %w", ErrPruneConfig, err)
		}
		return err
	}
	cutoff, err := time.Parse(time.RFC3339, cfg.ApprovedFinalizationCutoff)
	if err != nil || cfg.TimeoutMillis <= 0 {
		return ErrPruneConfig
	}
	cutoff = cutoff.Truncate(time.Microsecond)
	if err := validatePruneCutoff(cutoff); err != nil {
		return err
	}
	if args[0] == "execute" {
		if err := validatePruneBatchSize(cfg.BatchSize); err != nil {
			return err
		}
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.TimeoutMillis)*time.Millisecond)
	defer cancel()
	pool, err := postgres.NewJobCleanupPool(ctx, c.Owner, cfg.Postgres)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		err = errors.Join(err, postgres.ClosePool(closeCtx, pool))
	}()
	log := slog.Default().With("database", c.Owner, "queue", c.Scope.Queue, "kind", c.Scope.Kind, "cutoff", cutoff.UTC())
	if args[0] == "preview" {
		data, err := PreviewCompleted(ctx, pool, c.Scope, cutoff)
		if err != nil {
			return err
		}
		attrs := []any{
			"eligible_count", data.EligibleCount,
			"held_count", data.NonCompletedCount,
			"not_due_count", data.NotDueCount,
			"duration_seconds", time.Since(start).Seconds(),
		}
		if data.OldestEligibleSeconds != nil {
			attrs = append(attrs, "oldest_eligible_seconds", *data.OldestEligibleSeconds)
		}
		log.InfoContext(ctx, "job cleanup preview", attrs...)
		return nil
	}
	count, err := PruneCompleted(ctx, pool, c.Scope, cutoff, cfg.BatchSize)
	if err != nil {
		return err
	}
	log.InfoContext(ctx, "job cleanup", "deleted_count", count, "last_success_at", time.Now().UTC(),
		"duration_seconds", time.Since(start).Seconds())
	return nil
}
