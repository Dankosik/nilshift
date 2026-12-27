package resendremote

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              SourceConfig `yaml:"Source"`
	WorkloadTLS         rpctls.TLS   `yaml:"WorkloadTLS"`
	worker              mailworker.Worker
	conn                *grpc.ClientConn
}

type SourceConfig struct {
	Target        string `yaml:"Target"`
	ServerName    string `yaml:"ServerName"`
	TimeoutMillis int64  `yaml:"TimeoutMillis"`
}

func Command[C any](owner, configFile, peer string, client func(grpc.ClientConnInterface) C,
	prepare func(context.Context, C, mailworker.Delivery) (mailworker.Prepared, error),
) jobs.Command[Config] {
	cmd := jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
	}
	if client == nil || prepare == nil {
		return cmd
	}
	cmd.Prepare = func(ctx context.Context, c *Config, life *proc.Scope) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		source := c.Source
		if source.TimeoutMillis < 100 || source.TimeoutMillis > mailworker.MaxPrepareTimeout.Milliseconds() {
			return jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.OutOfRange)
		}
		sender, err := c.Prepare(life)
		if err != nil {
			return err
		}
		timeout := time.Duration(source.TimeoutMillis) * time.Millisecond
		if mailworker.ValidateTimeouts(timeout, sender.Timeout()) != nil {
			return jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.Conflict)
		}
		conn, err := rpcclient.ConnectWorkerTLS(peer, 64<<10,
			rpcclient.Target{Target: source.Target, TimeoutMillis: source.TimeoutMillis},
			c.WorkloadTLS, source.ServerName)
		if err != nil {
			return err
		}
		if err := life.OnClose(func(context.Context) error { return conn.Close() }); err != nil {
			return errors.Join(err, conn.Close())
		}
		remote := client(conn)
		if any(remote) == nil {
			return configerr.ErrAssembly
		}
		c.conn = conn
		c.worker = mailworker.Worker{
			Sender: sender, PrepareTimeout: timeout, SendTimeout: sender.Timeout(),
			Source: mailworker.RemoteSource(func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
				return prepare(ctx, remote, d)
			}),
		}
		return nil
	}
	cmd.Assemble = func(ctx context.Context, pool *pgxpool.Pool, c Config, life *proc.Scope) (*jobs.Registry, error) {
		c.worker.Pool = pool
		r, err := mailworker.Assemble(ctx, &c.worker, c.MaxWorkers, life, nil, nil)
		if err != nil {
			return nil, err
		}
		r.Ready = func(probe context.Context) bool { return rpcclient.Ready(probe, c.conn) }
		return r, nil
	}
	return cmd
}
