package smtpworker

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres   postgres.Config   `yaml:"Postgres"`
	SMTP       smtp.Config       `yaml:"SMTP"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

type Local struct {
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
}

func (l Local) Command(owner, configFile string) jobs.Command[Config] {
	return jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
		Prepare:   l.prepare,
	}
}

func (l Local) prepare(_ context.Context, cfg Config, _ *proc.Scope) (jobs.Assemble, error) {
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
	return func(ctx context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		w := &mailworker.Worker{
			Pool: pool, Sender: sender, SendTimeout: sender.Timeout(),
			Source: mailworker.TxSource(l.PrepareTx),
		}
		return mailworker.Assemble(ctx, w, count, l.CheckAccess, nil)
	}, nil
}
