//go:build unix

package peer

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestServeOnWildcardTCP(t *testing.T) {
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	_, port, err := net.SplitHostPort(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	c := service.Server{ListenOn: "0.0.0.0:" + port, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	server, err := NewTLSServer(c, peertest.TLSFiles(dir, "server"), []string{"quotes.test"}, func(*grpc.Server) {})
	if err != nil {
		t.Fatal(err)
	}
	startPeerServer(t, server, lis)
	conn, err := rpcclient.ConnectWorkerTLS("quotes", 4096, rpcclient.Target{Target: "127.0.0.1:" + port, TimeoutMillis: 1000}, peertest.TLSFiles(dir, "quotes.test"), "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)
	if lis.Addr().String() == c.ListenOn {
		return
	}
	for _, tc := range []struct{ network, bind, configured string }{
		{"tcp6", "[::]:0", "0.0.0.0"},
		{"tcp", "[::]:0", "127.0.0.1"},
		{"tcp", "[::1]:0", "0.0.0.0"},
	} {
		t.Run(tc.network+"_"+tc.bind, func(t *testing.T) {
			other, err := (&net.ListenConfig{}).Listen(t.Context(), tc.network, tc.bind)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			_, port, err := net.SplitHostPort(other.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			cfg := c
			cfg.ListenOn = net.JoinHostPort(tc.configured, port)
			srv, err := NewTLSServer(cfg, peertest.TLSFiles(dir, "server"), []string{"quotes.test"}, func(*grpc.Server) {})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := srv.ServeOn(ctx, other); !errors.Is(err, configerr.ErrAssembly) {
				t.Fatalf("accepted %s for %s: %v", other.Addr(), cfg.ListenOn, err)
			}
		})
	}
}
