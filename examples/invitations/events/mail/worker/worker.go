package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	mailsource "example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	process "example.com/backend/internal/platform/worker"
)

type SourceConfig = mailsource.Config

type Config struct {
	Postgres    postgres.Config   `yaml:"Postgres"`
	Source      SourceConfig      `yaml:"Source"`
	WorkloadTLS rpctls.TLS        `yaml:"WorkloadTLS"`
	Mail        resend.Config     `yaml:"Mail"`
	MaxWorkers  int               `yaml:"MaxWorkers"`
	Telemetry   *telemetry.Config `yaml:"Telemetry"`
}

func RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if pool == nil {
		return configerr.ErrAssembly
	}
	maxWorkers, err := mailworker.ResolveWorkerCount(cfg.MaxWorkers)
	if err != nil {
		return err
	}
	sender, err := resend.New(cfg.Mail)
	if err != nil {
		return fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	defer sender.CloseIdleConnections()
	prepareTimeout := cfg.Source.Timeout()
	if mailworker.ValidateTimeouts(prepareTimeout, sender.Timeout()) != nil {
		return jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.Conflict)
	}
	conn, err := mailsource.Connect(cfg.Source, cfg.WorkloadTLS)
	if err != nil {
		return err
	}
	err = Run(ctx, pool, sender, conn, maxWorkers, prepareTimeout, sender.Timeout(), nil)
	if !errors.Is(err, jobs.ErrDrainTimeout) {
		_ = conn.Close()
	}
	return err
}

func Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender,
	conn *grpc.ClientConn, maxWorkers int, prepareTimeout, sendTimeout time.Duration, beforeIntake process.BeforeIntake,
) error {
	if conn == nil {
		return jobs.ErrRegistry
	}
	source := invmailv1.NewInvitationsMailServiceClient(conn)
	w := &mailworker.Worker{
		Pool:   pool,
		Sender: sender,
		Source: mailworker.RemoteSource(func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			return mailsource.Prepare(ctx, source, d)
		}),
		PrepareTimeout: prepareTimeout,
		SendTimeout:    sendTimeout,
	}
	return mailworker.Run(ctx, w, maxWorkers, jobs.Runner{
		Ready:        func(probe context.Context) bool { return rpcclient.Ready(probe, conn) },
		BeforeIntake: beforeIntake,
	}, nil)
}
