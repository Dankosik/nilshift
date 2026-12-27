package resendworker

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	sender     *resend.Client
	Postgres   postgres.Config   `yaml:"Postgres"`
	Mail       resend.Config     `yaml:"Mail"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

type Local struct {
	CheckAccess      func(context.Context, *pgxpool.Pool) error
	PrepareTx        func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	BeforeMarkSentTx func(ctx context.Context, tx pgx.Tx, deliveryID string, receipt mail.Receipt) error
	Register         func(context.Context, *jobs.Registry, int) error
}

func (l Local) valid() bool {
	return l.CheckAccess != nil && l.PrepareTx != nil
}

func (l Local) Main(owner, configFile string) {
	cmd := jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
		Prepare: func(_ context.Context, c *Config, life *proc.Scope) error {
			_, err := c.Prepare(life)
			return err
		},
	}
	if l.valid() {
		cmd.Assemble = func(ctx context.Context, pool *pgxpool.Pool, c Config, life *proc.Scope) (*jobs.Registry, error) {
			return l.Assemble(ctx, pool, c.sender, c.MaxWorkers, c.sender.Timeout(), life)
		}
	}
	cmd.Main()
}

func (c *Config) Prepare(life *proc.Scope) (*resend.Client, error) {
	count, err := mailworker.ResolveWorkerCount(c.MaxWorkers)
	if err != nil {
		return nil, err
	}
	sender, err := resend.New(c.Mail)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	if err := life.OnClose(func(context.Context) error { sender.CloseIdleConnections(); return nil }); err != nil {
		sender.CloseIdleConnections()
		return nil, err
	}
	if err := mailworker.ValidateTimeouts(0, sender.Timeout()); err != nil {
		return nil, err
	}
	c.MaxWorkers = count
	c.sender = sender
	return sender, nil
}

func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if !l.valid() {
		return jobs.ErrRegistry
	}
	return jobs.RunWithPool(ctx, pool, func(startup context.Context, life *proc.Scope) (*jobs.Registry, error) {
		if _, err := cfg.Prepare(life); err != nil {
			return nil, err
		}
		return l.Assemble(startup, pool, cfg.sender, cfg.MaxWorkers, cfg.sender.Timeout(), life)
	})
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	return jobs.RunWithPool(ctx, pool, func(startup context.Context, life *proc.Scope) (*jobs.Registry, error) {
		return l.Assemble(startup, pool, sender, maxWorkers, sendTimeout, life)
	})
}

func (l Local) Assemble(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration, life *proc.Scope) (*jobs.Registry, error) {
	if !l.valid() {
		return nil, jobs.ErrRegistry
	}
	w := &mailworker.Worker{
		Pool:             pool,
		Sender:           sender,
		Source:           mailworker.TxSource(l.PrepareTx),
		BeforeMarkSentTx: l.BeforeMarkSentTx,
		SendTimeout:      sendTimeout,
	}
	if _, err := mailworker.ResolveWorkerCount(maxWorkers); err != nil {
		return nil, err
	}
	if err := w.ValidateWorker(); err != nil {
		return nil, err
	}
	if err := l.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	return mailworker.Assemble(ctx, w, maxWorkers, life, l.Register)
}
