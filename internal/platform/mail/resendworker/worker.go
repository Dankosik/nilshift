package resendworker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

type Config struct {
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
	BeforeIntake     worker.BeforeIntake
}

func (l Local) valid() bool {
	return l.CheckAccess != nil && l.PrepareTx != nil
}

func (l Local) Main(owner, configFile string) {
	var run func(context.Context, *pgxpool.Pool, Config) error
	if l.valid() {
		run = l.RunWithConfig
	}
	jobs.Command[Config]{
		Owner:      owner,
		ConfigFile: configFile,
		Postgres:   func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:        run,
	}.Main()
}

func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if !l.valid() {
		return jobs.ErrRegistry
	}
	maxWorkers, err := mailworker.ResolveWorkerCount(cfg.MaxWorkers)
	if err != nil {
		return err
	}
	sender, err := resend.New(cfg.Mail)
	if err != nil {
		return fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	err = l.Run(ctx, pool, sender, maxWorkers, sender.Timeout())
	if !errors.Is(err, worker.ErrDrainTimeout) {
		sender.CloseIdleConnections()
	}
	return err
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	if !l.valid() {
		return jobs.ErrRegistry
	}
	w := &mailworker.Worker{
		Pool:             pool,
		Sender:           sender,
		Source:           mailworker.TxSource(l.PrepareTx),
		BeforeMarkSentTx: l.BeforeMarkSentTx,
		SendTimeout:      sendTimeout,
	}
	return mailworker.Run(ctx, w, maxWorkers, jobs.Runner{
		CheckAccess:  func(check context.Context) error { return l.CheckAccess(check, pool) },
		BeforeIntake: l.BeforeIntake,
	}, l.Register)
}
