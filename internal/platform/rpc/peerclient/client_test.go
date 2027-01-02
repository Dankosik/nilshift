package peerclient_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peerclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestManagedTLSDependency(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	serverCreds, err := peertest.TLSFiles(dir, "server").ServerCredentials([]string{"worker.test"})
	if err != nil {
		t.Fatal(err)
	}
	probe := health.NewServer()
	probe.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	liveAddr := peertest.StartServer(t, func(g *grpc.Server) {
		healthpb.RegisterHealthServer(g, probe)
	}, grpc.Creds(serverCreds))

	closedLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	offlineAddr := closedLis.Addr().String()
	if err := closedLis.Close(); err != nil {
		t.Fatal(err)
	}

	caller := service.Caller{ListenOn: "127.0.0.2:8080", MaxBytes: 4096, TimeoutMillis: 1000}
	clientTLS := peertest.TLSFiles(dir, "worker.test")
	live := peerclient.Destination{
		Name: "orders", ServerName: "server.test", TLS: clientTLS,
		Peer: service.Peer{Target: liveAddr, TimeoutMillis: 500},
	}

	for _, tc := range []struct {
		name string
		dial func(*proc.Scope, peerclient.Destination, peerclient.Requirement) (*grpc.ClientConn, error)
	}{
		{"request", func(life *proc.Scope, d peerclient.Destination, req peerclient.Requirement) (*grpc.ClientConn, error) {
			return peerclient.TLS(life, caller, d, req)
		}},
		{"worker", func(life *proc.Scope, d peerclient.Destination, req peerclient.Requirement) (*grpc.ClientConn, error) {
			return peerclient.WorkerTLS(life, 4096, d, req)
		}},
	} {
		t.Run(tc.name+"/live", func(t *testing.T) {
			var conn *grpc.ClientConn
			resources, err := proc.Assemble(func(life *proc.Scope) error {
				var err error
				conn, err = tc.dial(life, live, peerclient.Required)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := resources.CheckAccess(t.Context()); err != nil {
				t.Fatalf("live required dependency: %v", err)
			}
			if err := resources.Close(t.Context()); err != nil || conn.GetState() != connectivity.Shutdown {
				t.Fatalf("live connection after cleanup: %v, %v", conn.GetState(), err)
			}
		})
	}

	offline := peerclient.Destination{
		Name: "orders", ServerName: "server.test", TLS: clientTLS,
		Peer: service.Peer{Target: offlineAddr, TimeoutMillis: 500},
	}
	for _, requirement := range []peerclient.Requirement{peerclient.Required, peerclient.Optional} {
		var offlineConn *grpc.ClientConn
		offlineRes, err := proc.Assemble(func(life *proc.Scope) error {
			var err error
			offlineConn, err = peerclient.TLS(life, caller, offline, requirement)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		err = offlineRes.CheckAccess(t.Context())
		if requirement == peerclient.Required && !errors.Is(err, peerclient.ErrUnavailable) || requirement == peerclient.Optional && err != nil {
			t.Errorf("offline dependency %v: %v", requirement, err)
		}
		if err := offlineRes.Close(t.Context()); err != nil || offlineConn.GetState() != connectivity.Shutdown {
			t.Fatalf("offline connection after cleanup: %v, %v", offlineConn.GetState(), err)
		}
	}
}

func TestAttachAndRequirementGuards(t *testing.T) {
	if _, err := proc.Assemble(func(life *proc.Scope) error {
		_, err := peerclient.Attach(life, nil, peerclient.Required)
		return err
	}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("Attach(nil) = %v, want ErrAssembly", err)
	}

	conn, err := rpcclient.ConnectLocal("seats", service.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096}, service.Peer{Target: "127.0.0.1:1234", TimeoutMillis: 100})
	if err != nil {
		t.Fatal(err)
	}
	res, err := proc.Assemble(func(life *proc.Scope) error {
		if _, err := peerclient.Attach(life, conn, 0); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("Attach(zero requirement) = %v, want ErrAssembly", err)
		}
		if conn.GetState() != connectivity.Shutdown {
			t.Fatalf("rejected Attach left connection open: %v", conn.GetState())
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := res.CheckAccess(t.Context()); err != nil {
		t.Fatalf("rejected Attach registered readiness check: %v", err)
	}
	if err := res.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	for _, invalid := range []peerclient.Requirement{0, 3} {
		if _, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := peerclient.Local(life, service.LocalConfig{}, "seats", service.Peer{}, invalid)
			return err
		}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("Local(invalid requirement %d) = %v, want ErrAssembly", invalid, err)
		}
		if _, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := peerclient.TLS(life, service.Caller{}, peerclient.Destination{}, invalid)
			return err
		}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("TLS(invalid requirement %d) = %v, want ErrAssembly", invalid, err)
		}
		if _, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := peerclient.WorkerTLS(life, 0, peerclient.Destination{}, invalid)
			return err
		}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("WorkerTLS(invalid requirement %d) = %v, want ErrAssembly", invalid, err)
		}
	}
}

func TestLocalValidationAndUnwind(t *testing.T) {
	if _, err := proc.Assemble(func(life *proc.Scope) error {
		_, err := peerclient.Local(life, service.LocalConfig{}, "seats", service.Peer{Target: "127.0.0.1:1234", TimeoutMillis: 100}, peerclient.Required)
		return err
	}); err == nil {
		t.Fatal("Local accepted invalid LocalConfig")
	}

	cfg := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:18080", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 1}
	var first *grpc.ClientConn
	var closed int
	res, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		first, err = peerclient.Local(life, cfg, "seats", service.Peer{Target: "127.0.0.1:1234", TimeoutMillis: 100}, peerclient.Required)
		if err != nil {
			return err
		}
		if err := life.OnClose(func(ctx context.Context) error {
			closed++
			return ctx.Err()
		}); err != nil {
			return err
		}
		_, err = peerclient.Local(life, cfg, "delay", service.Peer{}, peerclient.Optional)
		return err
	})
	if !errors.Is(err, configerr.ErrInvalid) || first == nil {
		t.Fatalf("assemble = %v; first=%v", err, first)
	}
	if err := res.Close(t.Context()); err != nil || first.GetState() != connectivity.Shutdown || closed != 1 {
		t.Fatalf("unwind close = %v; state=%v; closed=%d", err, first.GetState(), closed)
	}
}

func TestRequiredAndOptionalLocalReadiness(t *testing.T) {
	status := health.NewServer()
	status.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	liveAddr := peertest.StartServer(t, func(server *grpc.Server) {
		healthpb.RegisterHealthServer(server, status)
	})

	dead, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	cfg := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:18080", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 2}
	var required, optional *grpc.ClientConn
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		required, err = peerclient.Local(life, cfg, "seats", service.Peer{Target: liveAddr, TimeoutMillis: 500}, peerclient.Required)
		if err != nil {
			return err
		}
		optional, err = peerclient.Local(life, cfg, "forecast", service.Peer{Target: deadAddr, TimeoutMillis: 100}, peerclient.Optional)
		return err
	})
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	if err := resources.CheckAccess(t.Context()); err != nil {
		t.Fatalf("healthy required peer with unavailable optional peer: %v", err)
	}
	status.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	if err := resources.CheckAccess(t.Context()); !errors.Is(err, peerclient.ErrUnavailable) {
		t.Fatalf("unhealthy required peer: %v, want ErrUnavailable", err)
	}
	if err := resources.Close(t.Context()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if required.GetState() != connectivity.Shutdown || optional.GetState() != connectivity.Shutdown {
		t.Fatalf("connections not closed: required=%s optional=%s", required.GetState(), optional.GetState())
	}
}
