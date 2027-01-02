package resendremote_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendremote"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
)

func TestRemoteSourceLifetime(t *testing.T) {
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
	cfg.Mail.RequestTimeoutMillis = 6000

	for _, tc := range []struct {
		name          string
		millis        int64
		failAfterOpen bool
		drainTimeout  bool
		want          error
	}{
		{name: "below_min", millis: 99, want: jobs.ErrConfig},
		{name: "above_prepare_max", millis: 4000, want: jobs.ErrConfig},
		{name: "combined_over_budget", millis: 2501, want: jobs.ErrConfig},
		{name: "partial_start", millis: 2500, failAfterOpen: true, want: jobs.ErrAccess},
		{name: "at_budget", millis: 2500},
		{name: "drain_timeout", millis: 2500, drainTimeout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg
			c.Source.TimeoutMillis = tc.millis
			var conn *grpc.ClientConn
			cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", func(cc grpc.ClientConnInterface) health.HealthClient {
				var ok bool
				conn, ok = cc.(*grpc.ClientConn)
				if !ok {
					t.Fatal("expected a direct gRPC connection")
				}
				return health.NewHealthClient(cc)
			}, func(context.Context, health.HealthClient, mailworker.Delivery) (mailworker.Prepared, error) {
				return mailworker.Cancel("revoked"), nil
			})
			resources, err := proc.Assemble(func(life *proc.Scope) error {
				assemble, err := cmd.Prepare(t.Context(), c, life)
				if err != nil {
					return err
				}
				if assemble == nil {
					t.Fatal("prepared command has no assembler")
				}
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
