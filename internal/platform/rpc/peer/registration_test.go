package peer_test

import (
	"errors"
	"net"
	"testing"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestRegistrationFailurePrecedesListen(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	cfg := service.LocalConfig{Profile: "local", ListenOn: occupied.Addr().String(), TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 1}
	server, err := peer.NewServer(cfg, func(*grpc.Server) { panic("private-value") })
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Serve(t.Context()); !errors.Is(err, configerr.ErrAssembly) || err.Error() != "assembly_invalid" {
		t.Fatalf("registration failure = %v", err)
	}
}
