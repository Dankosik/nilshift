package peerclient_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestLocalUnwindsBeforeServing(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	c := managedhttp.Config{LocalConfig: service.LocalConfig{Profile: "local", ListenOn: occupied.Addr().String(), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 1}}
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
