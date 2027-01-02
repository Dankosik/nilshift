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
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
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

// Local binds local transactional mail preparation to a Resend mail worker.
type Local struct {
	CheckAccess  func(context.Context, *pgxpool.Pool) error
	PrepareTx    func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	BeforeIntake worker.BeforeIntake
}

// Command returns a managed jobs.Command that runs the Resend mail worker.
func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	return mailworker.LocalCommand(owner, configFile, l.source(), l.PrepareRegistration)
}

// PrepareRegistration validates l and cfg, opens the Resend sender owned by
// life, and returns a jobs.Registration capping MaxDeliveryAge to
// resend.IdempotencyWindow.
func (l Local) PrepareRegistration(cfg Config, life *proc.Scope) (jobs.Registration, error) {
	return mailworker.PrepareLocalRegistration(l.source(), func() (mailworker.LocalWorker, error) {
		prepared, err := cfg.Prepare(life)
		if err != nil {
			return mailworker.LocalWorker{}, err
		}
		return mailworker.LocalWorker{
			Sender:         prepared.Sender,
			MaxWorkers:     prepared.WorkerCount,
			SendTimeout:    prepared.Sender.Timeout(),
			MaxDeliveryAge: resend.IdempotencyWindow,
		}, nil
	})
}

// Prepare validates l, ctx, and cfg, opens the Resend sender owned by life, and
// returns a jobs.Assemble function capping MaxDeliveryAge to
// resend.IdempotencyWindow.
func (l Local) Prepare(ctx context.Context, cfg Config, life *proc.Scope) (jobs.Assemble, error) {
	return mailworker.PrepareLocalAssemble(ctx, l.source(), func() (jobs.Registration, error) {
		return l.PrepareRegistration(cfg, life)
	})
}

// RunWithConfig runs the Resend mail worker directly against pool using cfg.
func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	return mailworker.RunLocalWithConfig(ctx, pool, l.source(), func(life *proc.Scope) (jobs.Registration, error) {
		return l.PrepareRegistration(cfg, life)
	})
}

// Run runs the mail worker against pool with a caller-supplied Sender, worker
// count, and sendTimeout, capping MaxDeliveryAge to resend.IdempotencyWindow.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	return mailworker.RunLocal(ctx, pool, l.source(), mailworker.LocalWorker{
		Sender:         sender,
		MaxWorkers:     maxWorkers,
		SendTimeout:    sendTimeout,
		MaxDeliveryAge: resend.IdempotencyWindow,
	})
}

func (l Local) source() mailworker.LocalSource {
	return mailworker.LocalSource{
		CheckAccess:  l.CheckAccess,
		PrepareTx:    l.PrepareTx,
		BeforeIntake: l.BeforeIntake,
	}
}
