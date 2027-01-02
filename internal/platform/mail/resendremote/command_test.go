package resendremote_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resendremote"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service/configerr"
)

func testRemoteConfig(t *testing.T) resendremote.Config {
	t.Helper()
	dir := peertest.WriteStandardPKI(t, time.Now(), "dispatch.test")
	var cfg resendremote.Config
	cfg.Mail.From = "dispatch@example.test"
	cfg.Mail.APIKeyFile = filepath.Join(dir, "send.key")
	if err := os.WriteFile(cfg.Mail.APIKeyFile, []byte("re_test_key"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.WorkloadTLS = peertest.TLSFiles(dir, "dispatch.test")
	cfg.Source.Target = "127.0.0.1:1"
	cfg.Source.ServerName = "server.test"
	cfg.Source.TimeoutMillis = 2500
	cfg.Mail.RequestTimeoutMillis = 6000
	return cfg
}

func noopRemotePrepare[C any](context.Context, C, mailworker.Delivery) (mailworker.Prepared, error) {
	return mailworker.Cancel("revoked"), nil
}

func TestRemoteSourceLifetime(t *testing.T) {
	cfg := testRemoteConfig(t)

	for _, tc := range []struct {
		name          string
		millis        int64
		sendMillis    int64
		failAfterOpen bool
		drainTimeout  bool
		want          error
		wantReason    string
	}{
		{name: "below_min", millis: 99, want: jobs.ErrConfig, wantReason: string(configerr.OutOfRange)},
		{name: "at_min", millis: 100},
		{name: "at_max_prepare", millis: 3000, sendMillis: 5000},
		{name: "above_prepare_max", millis: 3001, sendMillis: 5000, want: jobs.ErrConfig, wantReason: string(configerr.OutOfRange)},
		{name: "combined_over_budget", millis: 2501, want: jobs.ErrConfig, wantReason: string(configerr.Conflict)},
		{name: "partial_start", millis: 2500, failAfterOpen: true, want: jobs.ErrAccess},
		{name: "at_budget", millis: 2500},
		{name: "drain_timeout", millis: 2500, drainTimeout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg
			c.Source.TimeoutMillis = tc.millis
			if tc.sendMillis > 0 {
				c.Mail.RequestTimeoutMillis = tc.sendMillis
			}
			var conn *grpc.ClientConn
			var built jobs.Assemble
			cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", func(cc grpc.ClientConnInterface) health.HealthClient {
				var ok bool
				conn, ok = cc.(*grpc.ClientConn)
				if !ok {
					t.Fatal("expected a direct gRPC connection")
				}
				return health.NewHealthClient(cc)
			}, noopRemotePrepare[health.HealthClient])
			resources, err := proc.Assemble(func(life *proc.Scope) error {
				assemble, err := cmd.Prepare(t.Context(), c, life)
				if err != nil {
					return err
				}
				if assemble == nil {
					t.Fatal("prepared command has no assembler")
				}
				built = assemble
				if tc.failAfterOpen {
					return jobs.ErrAccess
				}
				if tc.drainTimeout {
					return life.OnDrain(func(context.Context) error { return jobs.ErrDrainTimeout })
				}
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("prepare returned %v, want %v", err, tc.want)
			}
			if tc.wantReason != "" {
				d, ok := configerr.Details(err)
				if !ok || d.Field != "Source.TimeoutMillis" || d.Reason != tc.wantReason {
					t.Fatalf("configerr.Details(%v) = (%+v, %t), want Source.TimeoutMillis/%s", err, d, ok, tc.wantReason)
				}
			}
			if tc.want == nil && !tc.drainTimeout {
				reg, err := built(t.Context(), &pgxpool.Pool{}, nil)
				if err != nil {
					t.Fatalf("assemble() = %v", err)
				}
				if reg.Ready == nil {
					t.Fatal("assembled registry missing readiness probe")
				}
				if err := reg.Validate(); err != nil {
					t.Fatalf("assembled registry invalid: %v", err)
				}
			}
			resources.Stop()
			if errors.Is(tc.want, jobs.ErrConfig) {
				if conn != nil {
					t.Fatal("invalid budget opened a client")
				}
			} else if conn == nil || conn.GetState() == connectivity.Shutdown {
				t.Fatal("stopping closed the client before drain")
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err = resources.Close(ctx)
			if tc.drainTimeout {
				defer conn.Close()
				if !errors.Is(err, jobs.ErrDrainTimeout) || conn.GetState() == connectivity.Shutdown {
					t.Fatalf("drain timeout lost the active client: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if conn != nil && conn.GetState() != connectivity.Shutdown {
				t.Fatal("client still open after release")
			}
		})
	}
}

type stubClient struct{}

func TestCommandValidationAndNilClients(t *testing.T) {
	cfg := testRemoteConfig(t)

	t.Run("missing_callbacks", func(t *testing.T) {
		noClient := resendremote.Command[health.HealthClient]("dispatch", "worker.yaml", "warehouse", nil, noopRemotePrepare[health.HealthClient])
		noPrepare := resendremote.Command("dispatch", "worker.yaml", "warehouse", health.NewHealthClient, nil)
		if noClient.Prepare != nil || noPrepare.Prepare != nil {
			t.Fatal("expected nil Prepare when callbacks are omitted")
		}
		if err := noClient.Run(t.Context(), cfg); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Run without client = %v, want jobs.ErrRegistry", err)
		}
		if err := noPrepare.Run(t.Context(), cfg); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Run without prepare = %v, want jobs.ErrRegistry", err)
		}
	})

	t.Run("canceled_context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", health.NewHealthClient, noopRemotePrepare[health.HealthClient])
		if _, err := cmd.Prepare(ctx, cfg, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("Prepare(canceled) = %v, want context.Canceled", err)
		}
	})

	t.Run("nil_interface_client", func(t *testing.T) {
		var conn *grpc.ClientConn
		cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", func(cc grpc.ClientConnInterface) health.HealthClient {
			conn, _ = cc.(*grpc.ClientConn)
			return nil
		}, noopRemotePrepare[health.HealthClient])
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := cmd.Prepare(t.Context(), cfg, life)
			return err
		})
		if !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("nil interface client returned %v, want configerr.ErrAssembly", err)
		}
		closeCtx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if err := resources.Close(closeCtx); err != nil {
			t.Fatal(err)
		}
		if conn == nil || conn.GetState() != connectivity.Shutdown {
			t.Fatal("expected opened gRPC connection to shut down on assembly error")
		}
	})

	t.Run("typed_nil_pointer_client", func(t *testing.T) {
		var conn *grpc.ClientConn
		cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", func(cc grpc.ClientConnInterface) *stubClient {
			conn, _ = cc.(*grpc.ClientConn)
			return nil
		}, noopRemotePrepare[*stubClient])
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := cmd.Prepare(t.Context(), cfg, life)
			return err
		})
		if !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("typed-nil pointer client returned %v, want configerr.ErrAssembly", err)
		}
		closeCtx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if err := resources.Close(closeCtx); err != nil {
			t.Fatal(err)
		}
		if conn == nil || conn.GetState() != connectivity.Shutdown {
			t.Fatal("expected opened gRPC connection to shut down on typed-nil client")
		}
	})

	t.Run("value_struct_client_accepted", func(t *testing.T) {
		cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", func(grpc.ClientConnInterface) stubClient {
			return stubClient{}
		}, noopRemotePrepare[stubClient])
		var built jobs.Assemble
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			var prepErr error
			built, prepErr = cmd.Prepare(t.Context(), cfg, life)
			return prepErr
		})
		if err != nil || built == nil {
			t.Fatalf("value struct client Prepare = (%v, %v)", built != nil, err)
		}
		closeCtx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if err := resources.Close(closeCtx); err != nil {
			t.Fatal(err)
		}
	})
}
