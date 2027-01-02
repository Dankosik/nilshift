// Package resendremote builds managed Resend mail workers that fetch email
// preparation data from a remote peer service over mTLS gRPC.
package resendremote

import (
	"context"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/rpc/peerclient"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	minPrepareTimeout      = 100 * time.Millisecond
	maxSourceResponseBytes = 64 << 10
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
func Command[C any](
	owner, configFile, peer string,
	client func(grpc.ClientConnInterface) C,
	prepare func(context.Context, C, mailworker.Delivery) (mailworker.Prepared, error),
) jobs.Command[Config] {
	cmd := jobs.Command[Config]{
		Owner:      owner,
		ConfigFile: configFile,
	}
	if client == nil || prepare == nil {
		return cmd
	}
	remote := remoteCommand[C]{
		peer:    peer,
		client:  client,
		prepare: prepare,
	}
	cmd.Prepare = remote.prepareWorker
	return cmd
}

type remoteCommand[C any] struct {
	peer    string
	client  func(grpc.ClientConnInterface) C
	prepare func(context.Context, C, mailworker.Delivery) (mailworker.Prepared, error)
}

func (r remoteCommand[C]) prepareWorker(ctx context.Context, cfg Config, life *proc.Scope) (jobs.Assemble, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prepareTimeout, err := parsePrepareTimeout(cfg.Source.TimeoutMillis)
	if err != nil {
		return nil, err
	}
	prepared, err := cfg.Prepare(life)
	if err != nil {
		return nil, err
	}
	if mailworker.ValidateTimeouts(prepareTimeout, prepared.Sender.Timeout()) != nil {
		return nil, jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.Conflict)
	}
	conn, err := peerclient.WorkerTLS(life, maxSourceResponseBytes, peerclient.Destination{
		Name:       r.peer,
		ServerName: cfg.Source.ServerName,
		TLS:        cfg.WorkloadTLS,
		Peer: rpcclient.Target{
			Target:        cfg.Source.Target,
			TimeoutMillis: cfg.Source.TimeoutMillis,
		},
	}, peerclient.Optional)
	if err != nil {
		return nil, err
	}
	remote := r.client(conn)
	if isNilClient(remote) {
		return nil, configerr.ErrAssembly
	}
	source := mailworker.RemoteSource(func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
		return r.prepare(ctx, remote, d)
	})
	return assemble(prepared, conn, source, prepareTimeout), nil
}

func parsePrepareTimeout(ms int64) (time.Duration, error) {
	if ms < minPrepareTimeout.Milliseconds() || ms > mailworker.MaxPrepareTimeout.Milliseconds() {
		return 0, jobs.ErrConfig.Field("Source.TimeoutMillis", configerr.OutOfRange)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func isNilClient(val any) bool {
	if val == nil {
		return true
	}
	v := reflect.ValueOf(val)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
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
