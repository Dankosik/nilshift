package peerapi_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestServiceRequiresMethods(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "reader.test")
	c := peerapi.Config{
		Server: service.Server{ListenOn: "127.0.0.1:8801", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
		TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: []string{"reader.test"},
	}
	mount := func(*grpc.Server) {}
	methods := []string{"/schedule.Route/Read"}
	if server, err := peerapi.Service(c, nil, mount); server != nil || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("service with no methods: %v", err)
	}
	if _, err := peerapi.Service(c, methods, mount); err != nil {
		t.Fatal(err)
	}
}
