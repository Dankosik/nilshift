package peerapi_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	readMethod  = "/schedule.v1.Schedule/Read"
	writeMethod = "/schedule.v1.Schedule/Write"
)

func scheduleDesc() grpc.ServiceDesc {
	handler := func(fullMethod string) grpc.MethodHandler {
		return func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			req := new(healthpb.HealthCheckRequest)
			if err := dec(req); err != nil {
				return nil, err
			}
			fn := func(context.Context, any) (any, error) {
				return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
			}
			if interceptor == nil {
				return fn(ctx, req)
			}
			return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod}, fn)
		}
	}
	return grpc.ServiceDesc{
		ServiceName: "schedule.v1.Schedule",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Read", Handler: handler(readMethod)},
			{MethodName: "Write", Handler: handler(writeMethod)},
		},
	}
}

func TestServiceRequiresRegisteredGrants(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "reader.test")
	c := peerapi.Config{
		Server: service.Server{ListenOn: "127.0.0.1:8801", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
		TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: []string{"reader.test"},
	}
	mount := func(*grpc.Server) {}
	rawMethods := []string{readMethod}
	methods := peerapi.Allow(rawMethods...)
	rawMethods[0] = "invalid"
	if got, ok := methods("reader.test"); !ok || len(got) != 1 || got[0] != readMethod {
		t.Fatalf("Allow aliased caller slice: got=%v ok=%t", got, ok)
	} else {
		got[0] = "mutated"
	}
	if got, ok := methods("reader.test"); !ok || len(got) != 1 || got[0] != readMethod {
		t.Fatalf("Allow aliased returned slice: got=%v ok=%t", got, ok)
	}

	if server, err := peerapi.Service(c, nil, mount); server != nil || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("service with no policy: %v", err)
	}

	dup := c
	dup.AllowedPeers = []string{"reader.test", "reader.test"}
	if server, err := peerapi.Service(dup, methods, mount); server != nil || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("duplicate peers: %v", err)
	} else if diag, ok := configerr.Diagnostic(err); !ok || diag != "configuration_invalid component=rpc field=AllowedPeers reason=conflict" {
		t.Fatalf("duplicate peers diagnostic = (%q, %t)", diag, ok)
	}

	if server, err := peerapi.Service(c, func(string) ([]string, bool) { return nil, false }, mount); server != nil || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("unrecognized peer: %v", err)
	} else if diag, ok := configerr.Diagnostic(err); !ok || diag != "configuration_invalid component=rpc field=AllowedPeers reason=invalid" {
		t.Fatalf("unrecognized peer diagnostic = (%q, %t)", diag, ok)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	c.Server.ListenOn = lis.Addr().String()
	server, err := peerapi.Service(c, methods, mount)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Serve(t.Context()); !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("unregistered grant must fail before listen: %v", err)
	}
	server, err = peerapi.Service(c, peerapi.Allow(), mount)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Serve(t.Context()); !errors.Is(err, peer.ErrListen) {
		t.Fatalf("health-only grants must reach listen: %v", err)
	}
}

func TestServiceEnforcesPerPeerGrants(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "writer.test", "reader.test", "probe.test")
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	c := peerapi.Config{
		Server:       service.Server{ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000},
		TLS:          peertest.TLSFiles(dir, "server"),
		AllowedPeers: []string{"writer.test", "reader.test", "probe.test"},
	}
	var methods [2]string
	policy := func(peerDNS string) ([]string, bool) {
		switch peerDNS {
		case "writer.test":
			methods = [2]string{writeMethod, readMethod}
			return methods[:], true
		case "reader.test":
			methods[0] = readMethod
			return methods[:1], true
		case "probe.test":
			return nil, true
		default:
			return nil, false
		}
	}
	desc := scheduleDesc()
	srv, err := peerapi.Service(c, policy, func(g *grpc.Server) {
		g.RegisterService(&desc, struct{}{})
	})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.ServeOn(t.Context(), lis) }()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	dial := func(name string) *grpc.ClientConn {
		t.Helper()
		conn, err := rpcclient.ConnectWorkerTLS("schedule", 4096, service.Peer{Target: addr, TimeoutMillis: 2000}, peertest.TLSFiles(dir, name), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("health check for %s: %v, %v", name, resp, err)
		}
		return conn
	}

	writer := dial("writer.test")
	reader := dial("reader.test")
	probe := dial("probe.test")

	for _, tc := range []struct {
		name     string
		conn     *grpc.ClientConn
		method   string
		wantCode codes.Code
	}{
		{"writer_read", writer, readMethod, codes.OK},
		{"writer_write", writer, writeMethod, codes.OK},
		{"reader_read", reader, readMethod, codes.OK},
		{"reader_write", reader, writeMethod, codes.PermissionDenied},
		{"probe_read", probe, readMethod, codes.PermissionDenied},
		{"probe_write", probe, writeMethod, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.conn.Invoke(t.Context(), tc.method, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse))
			if status.Code(err) != tc.wantCode {
				t.Fatalf("Invoke(%s) = %v, want %s", tc.method, err, tc.wantCode)
			}
		})
	}
}

func TestMainReportsStartupFailures(t *testing.T) {
	if file := os.Getenv("PEERAPI_TEST_CONFIG"); file != "" {
		os.Args = []string{"schedule"}
		var methods peerapi.Methods
		switch os.Getenv("PEERAPI_TEST_MODE") {
		case "missing_policy":
		case "unregistered":
			methods = peerapi.Allow(readMethod)
		default:
			methods = peerapi.Allow()
		}
		peerapi.Main("schedule", file, methods, func(*grpc.Server) {})
		return
	}

	dir := peertest.WriteStandardPKI(t, time.Now(), "reader.test")
	files := peertest.TLSFiles(dir, "server")
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := fmt.Sprintf(`Server:
  ListenOn: %s
  TimeoutMillis: 500
  MaxBytes: 4096
  MaxConcurrent: 2
  ShutdownWaitMillis: 4000
TLS:
  CAFile: %s
  CertFile: %s
  KeyFile: %s
AllowedPeers:
  - reader.test
`, occupied.Addr(), files.CAFile, files.CertFile, files.KeyFile)

	for _, tc := range []struct {
		name string
		mode string
		want string
	}{
		{"missing_policy", "missing_policy", "schedule assembly_invalid\n"},
		{"unregistered", "unregistered", "schedule configuration_invalid component=rpc field=AllowedMethods reason=conflict\n"},
		{"occupied_port", "health_only", "schedule listen_failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "schedule.yaml")
			if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainReportsStartupFailures$")
			cmd.Env = append(os.Environ(), "PEERAPI_TEST_CONFIG="+file, "PEERAPI_TEST_MODE="+tc.mode)
			out, err := cmd.CombinedOutput()
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || string(out) != tc.want {
				t.Fatalf("got %v %q, want exit 1 and %q", err, out, tc.want)
			}
		})
	}
}
