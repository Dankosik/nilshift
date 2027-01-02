// Package resendremote builds managed Resend mail workers that fetch email
// preparation data from a remote peer service over mTLS gRPC.
package resendremote

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/rpc/peerclient"
	"example.com/backend/internal/platform/service/configerr"
)

// Config combines Resend worker settings with remote gRPC source and workload
// mTLS settings.
type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              SourceConfig `yaml:"Source"`
	WorkloadTLS         rpctls.TLS   `yaml:"WorkloadTLS"`
}

// SourceConfig identifies the remote mTLS gRPC mail-source peer and its
// preparation RPC timeout (100ms to mailworker.MaxPrepareTimeout).
type SourceConfig struct {
	Target        string `yaml:"Target"`
	ServerName    string `yaml:"ServerName"`
	TimeoutMillis int64  `yaml:"TimeoutMillis"`
}

// Command returns a managed jobs.Command that connects to the remote mail
// source over mTLS gRPC (64 KiB max response size), validates prepare+send
// timeouts against mailworker.MaxPrepareAndSendTimeout, caps MaxDeliveryAge to
// resend.IdempotencyWindow, and gates worker readiness on rpcclient.Ready.
func Command[C any](owner, configFile, peer string, client func(grpc.ClientConnInterface) C,
	prepare func(context.Context, C, mailworker.Delivery) (mailworker.Prepared, error),
) jobs.Command[Config] {
	cmd := jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
	}
	if client == nil || prepare == nil {
		return cmd
	}
	cmd.Prepare = func(ctx context.Context, c Config, life *proc.Scope) (jobs.Assemble, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		source := c.Source
		if source.TimeoutMillis < 100 || source.TimeoutMillis > mailworker.MaxPrepareTimeout.Milliseconds() {
			return nil, jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.OutOfRange)
		}
		prepared, err := c.Prepare(life)
		if err != nil {
			return nil, err
		}
		prepareTimeout := time.Duration(source.TimeoutMillis) * time.Millisecond
		if mailworker.ValidateTimeouts(prepareTimeout, prepared.Sender.Timeout()) != nil {
			return nil, jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.Conflict)
		}
		conn, err := peerclient.WorkerTLS(life, 64<<10, peerclient.Destination{
			Name: peer, ServerName: source.ServerName, TLS: c.WorkloadTLS,
			Peer: rpcclient.Target{Target: source.Target, TimeoutMillis: source.TimeoutMillis},
		}, peerclient.Optional)
		if err != nil {
			return nil, err
		}
		remote := client(conn)
		if any(remote) == nil {
			return nil, configerr.ErrAssembly
		}
		remoteSource := mailworker.RemoteSource(func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			return prepare(ctx, remote, d)
		})
		return assemble(prepared, conn, remoteSource, prepareTimeout), nil
	}
	return cmd
}

func assemble(prepared resendworker.Prepared, conn *grpc.ClientConn, source mailworker.Source, prepareTimeout time.Duration) jobs.Assemble {
	return func(ctx context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		w := &mailworker.Worker{
			Pool:           pool,
			Sender:         prepared.Sender,
			Source:         source,
			PrepareTimeout: prepareTimeout,
			SendTimeout:    prepared.Sender.Timeout(),
			MaxDeliveryAge: resend.IdempotencyWindow,
		}
		r, err := mailworker.Assemble(ctx, w, prepared.WorkerCount, nil, nil)
		if err != nil {
			return nil, err
		}
		r.Ready = func(probe context.Context) bool { return rpcclient.Ready(probe, conn) }
		return r, nil
	}
}
