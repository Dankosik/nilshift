// Package smtpworker assembles River mail workers backed by local PostgreSQL
// preparation and mandatory-TLS SMTP delivery.
package smtpworker

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

// Config holds River worker, SMTP client, and concurrency settings.
type Config struct {
	jobs.Config `yaml:",inline"`
	SMTP        smtp.Config `yaml:"SMTP"`
	// MaxWorkers sets River worker concurrency; zero uses mailworker's default (2).
	MaxWorkers int `yaml:"MaxWorkers"`
}

// Local binds product-specific database privilege checks and transactional mail
// preparation to an SMTP worker.
type Local struct {
	CheckAccess  func(context.Context, *pgxpool.Pool) error
	PrepareTx    func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	BeforeIntake worker.BeforeIntake
}

func (l Local) source() mailworker.LocalSource {
	return mailworker.LocalSource{
		CheckAccess:  l.CheckAccess,
		PrepareTx:    l.PrepareTx,
		BeforeIntake: l.BeforeIntake,
	}
}

// Command returns a managed jobs.Command that runs the SMTP mail worker.
func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	return mailworker.LocalCommand(owner, configFile, l.source(), func(cfg Config, _ *proc.Scope) (jobs.Registration, error) {
		return l.PrepareRegistration(cfg)
	})
}

// Run runs the SMTP mail worker directly against pool using cfg.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	return mailworker.RunLocalWithConfig(ctx, pool, l.source(), func(*proc.Scope) (jobs.Registration, error) {
		return l.PrepareRegistration(cfg)
	})
}

// PrepareRegistration validates cfg and l, builds the SMTP sender, and returns
// a jobs.Registration that wires the mailworker into a shared jobs.Registry.
func (l Local) PrepareRegistration(cfg Config) (jobs.Registration, error) {
	return mailworker.PrepareLocalRegistration(l.source(), func() (mailworker.LocalWorker, error) {
		count, err := mailworker.ResolveWorkerCount(cfg.MaxWorkers)
		if err != nil {
			return mailworker.LocalWorker{}, err
		}
		sender, err := smtp.New(cfg.SMTP)
		if err != nil {
			return mailworker.LocalWorker{}, fmt.Errorf("%w: %w", jobs.ErrConfig, err)
		}
		return mailworker.LocalWorker{
			Sender:      sender,
			MaxWorkers:  count,
			SendTimeout: sender.Timeout(),
		}, nil
	})
}
