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
		open := peerclient.Local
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
				first, err = peerclient.Local(life, c.LocalConfig, "seats", service.Peer{Target: "127.0.0.1:1234", TimeoutMillis: 100})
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
					_, err = peerclient.Local(life, c.LocalConfig, "delay", service.Peer{})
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
