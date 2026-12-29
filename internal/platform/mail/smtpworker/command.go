package smtpworker

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/proc"
)

type Config struct {
	jobs.Config `yaml:",inline"`
	SMTP        smtp.Config `yaml:"SMTP"`
	MaxWorkers  int         `yaml:"MaxWorkers"`
}

type Local struct {
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
}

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
