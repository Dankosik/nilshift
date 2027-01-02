// Package resendworker assembles River mail workers backed by local PostgreSQL
// preparation and the Resend API client, capping delivery age to Resend's
// idempotency window.
package resendworker

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

// Config holds River worker, Resend client, and concurrency settings.
type Config struct {
	jobs.Config `yaml:",inline"`
	Mail        resend.Config `yaml:"Mail"`
	// MaxWorkers sets River worker concurrency; zero uses mailworker's default (2).
	MaxWorkers int `yaml:"MaxWorkers"`
}

// Prepared holds the opened Resend client and validated worker concurrency
// produced by Config.Prepare.
type Prepared struct {
	Sender      *resend.Client
	WorkerCount int
}

// Local binds local transactional mail preparation to a Resend mail worker.
type Local struct {
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	// Register optionally adds extra River workers or checks to the assembled registry.
	Register     func(context.Context, *jobs.Registry, int) error
	BeforeIntake worker.BeforeIntake
}

func (l Local) valid() bool {
	return l.CheckAccess != nil && l.PrepareTx != nil
}

// Command returns a managed jobs.Command that runs the Resend mail worker.
func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	cmd := jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		BeforeIntake: l.BeforeIntake,
	}
	if l.valid() {
		cmd.Prepare = l.Prepare
	}
	return cmd
}

// Prepare resolves worker concurrency, opens the Resend client, and registers
// idle-connection cleanup on life.
func (c Config) Prepare(life *proc.Scope) (Prepared, error) {
	count, err := mailworker.ResolveWorkerCount(c.MaxWorkers)
	if err != nil {
		return Prepared{}, err
	}
	sender, err := resend.New(c.Mail)
	if err != nil {
		return Prepared{}, fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	if err := life.OwnClose(sender.CloseIdleConnections); err != nil {
		return Prepared{}, err
	}
	return Prepared{Sender: sender, WorkerCount: count}, nil
}

// Prepare validates l and cfg, opens the Resend sender owned by life, and
// returns a jobs.Assemble function capping MaxDeliveryAge to
// resend.IdempotencyWindow.
func (l Local) Prepare(_ context.Context, cfg Config, life *proc.Scope) (jobs.Assemble, error) {
	if !l.valid() {
		return nil, jobs.ErrRegistry
	}
	prepared, err := cfg.Prepare(life)
	if err != nil {
		return nil, err
	}
	return l.assemble(prepared.Sender, prepared.WorkerCount, prepared.Sender.Timeout()), nil
}

// RunWithConfig runs the Resend mail worker directly against pool using cfg.
func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if !l.valid() {
		return jobs.ErrRegistry
	}
	runner := jobs.Runner{BeforeIntake: l.BeforeIntake}
	return runner.RunWithPool(ctx, pool, jobs.Prepared(func(startup context.Context, life *proc.Scope) (jobs.Assemble, error) {
		return l.Prepare(startup, cfg, life)
	}))
}

// Run runs the mail worker against pool with a caller-supplied Sender, worker
// count, and sendTimeout, capping MaxDeliveryAge to resend.IdempotencyWindow.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	runner := jobs.Runner{BeforeIntake: l.BeforeIntake}
	return runner.RunWithPool(ctx, pool, l.assemble(sender, maxWorkers, sendTimeout))
}

func (l Local) assemble(sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) jobs.Assemble {
	return func(ctx context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		if !l.valid() {
			return nil, jobs.ErrRegistry
		}
		w := &mailworker.Worker{
			Pool:           pool,
			Sender:         sender,
			Source:         mailworker.TxSource(l.PrepareTx),
			MaxDeliveryAge: resend.IdempotencyWindow,
			SendTimeout:    sendTimeout,
		}
		return mailworker.Assemble(ctx, w, maxWorkers, l.CheckAccess, l.Register)
	}
}
