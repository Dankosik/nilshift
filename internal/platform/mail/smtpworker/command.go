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
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
}

// Command returns a managed jobs.Command that runs the SMTP mail worker.
func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Prepare: l.prepare,
	}
}

func (l Local) prepare(_ context.Context, cfg Config, _ *proc.Scope) (jobs.Assemble, error) {
	register, err := l.PrepareRegistration(cfg)
	if err != nil {
		return nil, err
	}
	return register.Assemble, nil
}

// PrepareRegistration validates cfg and l, builds the SMTP sender, and returns
// a jobs.Registration that wires the mailworker into a shared jobs.Registry.
func (l Local) PrepareRegistration(cfg Config) (jobs.Registration, error) {
	if l.CheckAccess == nil || l.PrepareTx == nil {
		return nil, jobs.ErrRegistry
	}
	count, err := mailworker.ResolveWorkerCount(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	sender, err := smtp.New(cfg.SMTP)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	return func(r *jobs.Registry, pool *pgxpool.Pool) error {
		w := &mailworker.Worker{
			Pool: pool, Sender: sender, SendTimeout: sender.Timeout(),
			Source: mailworker.TxSource(l.PrepareTx),
		}
		return w.Register(r, count, l.CheckAccess)
	}, nil
}
