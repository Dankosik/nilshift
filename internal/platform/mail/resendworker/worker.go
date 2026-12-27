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
	"example.com/backend/internal/platform/worker"
)

type Config struct {
	Postgres   postgres.Config   `yaml:"Postgres"`
	Mail       resend.Config     `yaml:"Mail"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

type Prepared struct {
	Sender      *resend.Client
	WorkerCount int
}

type Local struct {
	CheckAccess      func(context.Context, *pgxpool.Pool) error
	PrepareTx        func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	BeforeMarkSentTx func(ctx context.Context, tx pgx.Tx, deliveryID string, receipt mail.Receipt) error
	Register         func(context.Context, *jobs.Registry, int) error
	BeforeIntake     worker.BeforeIntake
}

func (l Local) valid() bool {
	return l.CheckAccess != nil && l.PrepareTx != nil
}

func (l Local) Main(owner, configFile string) {
	cmd := jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		BeforeIntake: l.BeforeIntake,
		Postgres:     func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:    func(c *Config) *telemetry.Config { return c.Telemetry },
	}
	if l.valid() {
		cmd.Prepare = l.Prepare
	}
	cmd.Main()
}

func (c Config) Prepare(life *proc.Scope) (Prepared, error) {
	count, err := mailworker.ResolveWorkerCount(c.MaxWorkers)
	if err != nil {
		return Prepared{}, err
	}
	sender, err := OpenClient(c.Mail, life)
	if err != nil {
		return Prepared{}, err
	}
	return Prepared{Sender: sender, WorkerCount: count}, nil
}

func OpenClient(cfg resend.Config, life *proc.Scope) (*resend.Client, error) {
	client, err := resend.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	if err := life.OwnClose(client.CloseIdleConnections); err != nil {
		return nil, err
	}
	return client, nil
}

func (l Local) Prepare(_ context.Context, cfg Config, life *proc.Scope) (jobs.Assemble, error) {
	if !l.valid() {
		return nil, jobs.ErrRegistry
	}
	prepared, err := cfg.Prepare(life)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		return l.Assemble(ctx, pool, prepared, life)
	}, nil
}

func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if !l.valid() {
		return jobs.ErrRegistry
	}
	return (jobs.Runner{BeforeIntake: l.BeforeIntake}).RunWithPool(ctx, pool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		assemble, err := l.Prepare(startup, cfg, life)
		if err != nil {
			return nil, err
		}
		return assemble(startup, pool, life)
	})
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	return (jobs.Runner{BeforeIntake: l.BeforeIntake}).RunWithPool(ctx, pool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		return l.assemble(startup, pool, sender, maxWorkers, sendTimeout, life)
	})
}

func (l Local) Assemble(ctx context.Context, pool *pgxpool.Pool, prepared Prepared, life *proc.Scope) (*jobs.Registry, error) {
	if prepared.Sender == nil {
		return nil, jobs.ErrRegistry
	}
	return l.assemble(ctx, pool, prepared.Sender, prepared.WorkerCount, prepared.Sender.Timeout(), life)
}

func (l Local) assemble(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration, life *proc.Scope) (*jobs.Registry, error) {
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
	return mailworker.Assemble(ctx, w, maxWorkers, life, l.CheckAccess, l.Register)
}
