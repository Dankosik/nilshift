package peerclient_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestRequiredLocalTracksUnavailablePeer(t *testing.T) {
	addr, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer addr.Close()
	cfg := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2}
	target := service.Peer{Target: addr.Addr().String(), TimeoutMillis: 100}
	for _, required := range []bool{false, true} {
		open := peerclient.OptionalLocal
		if required {
			open = peerclient.RequiredLocal
		}
		var conn *grpc.ClientConn
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			var openErr error
			conn, openErr = open(life, cfg, "stock", target)
			return openErr
		})
		if err != nil || conn == nil {
			t.Fatalf("required=%v, conn=%v err=%v", required, conn, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err = resources.CheckAccess(ctx)
		cancel()
		if closeErr := resources.Close(t.Context()); closeErr != nil {
			t.Fatal(closeErr)
		}
		if required && !errors.Is(err, peerclient.ErrUnavailable) || !required && err != nil {
			t.Fatalf("required=%v, access=%v", required, err)
		}
	}
}

func TestLocalUnwindsBeforeServing(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	c := managedhttp.Config{Profile: "local", ListenOn: occupied.Addr().String(), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 1}
	for _, tc := range []struct {
		name string
		want error
	}{
		{"second", configerr.ErrInvalid}, {"mount", proc.ErrAssembly}, {"bind", web.ErrListen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first *grpc.ClientConn
			var closed int
			err := managedhttp.RunLocal(t.Context(), "schedule", c, func(mux *http.ServeMux, c managedhttp.Config, life *proc.Scope) error {
				var err error
				first, err = peerclient.RequiredLocal(life, c.LocalConfig, "seats", service.Peer{Target: "127.0.0.1:1234", TimeoutMillis: 100})
				if err != nil {
					return err
				}
				if err := life.OnClose(func(ctx context.Context) error {
					closed++
					select {
					case <-life.Stopping():
					default:
						t.Error("close before stop")
					}
					return ctx.Err()
				}); err != nil {
					return err
				}
				if tc.name == "second" {
					_, err = peerclient.OptionalLocal(life, c.LocalConfig, "delay", service.Peer{})
					return err
				}
				mux.Handle("/", http.NotFoundHandler())
				if tc.name == "mount" {
					mux.Handle("/", http.NotFoundHandler())
				}
				return nil
			})
			if !errors.Is(err, tc.want) || first == nil || first.GetState() != connectivity.Shutdown || closed != 1 {
				t.Fatalf("startup = %v; closed = %d", err, closed)
			}
		})
	}
}

func TestRequiredAndOptionalLocalReadiness(t *testing.T) {
	live, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	status := health.NewServer()
	status.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, status)
	go func() { _ = server.Serve(live) }()
	t.Cleanup(func() {
		server.Stop()
		_ = live.Close()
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
		required, err = peerclient.RequiredLocal(life, cfg, "seats", service.Peer{Target: live.Addr().String(), TimeoutMillis: 500})
		if err != nil {
			return err
		}
		optional, err = peerclient.OptionalLocal(life, cfg, "forecast", service.Peer{Target: deadAddr, TimeoutMillis: 100})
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
