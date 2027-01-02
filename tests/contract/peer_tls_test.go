package contract_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/contract/rpc/gen/ratesv1"
	"example.com/backend/tests/fixtures/mtls"
)

type countedRates struct {
	ratesv1.UnimplementedRatesServiceServer
	calls atomic.Int32
}

type pausableClient struct {
	net.Conn
	paused *atomic.Bool
	resume <-chan struct{}
}

func (c pausableClient) Read(dst []byte) (int, error) {
	n, err := c.Conn.Read(dst)
	if c.paused.Load() {
		<-c.resume
	}
	return n, err
}

func (s *countedRates) GetRate(_ context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	s.calls.Add(1)
	return &ratesv1.GetRateResponse{Tier: req.Tier, RateBps: new(int64(250))}, nil
}

func peerFiles(dir, role string) peer.TLS {
	return peer.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, role+".pem"),
		KeyFile:  filepath.Join(dir, role+".key"),
	}
}

type inProcessPeer struct {
	stop  context.CancelFunc
	done  chan error
	rates *countedRates
	once  sync.Once
}

func (p *inProcessPeer) wait(t *testing.T) {
	t.Helper()
	p.once.Do(func() {
		p.stop()
		if err := <-p.done; err != nil {
			t.Errorf("protected peer server exited with error: %v", err)
		}
	})
}

func startProtectedRates(t *testing.T, addr, dir string) *inProcessPeer {
	t.Helper()
	c := service.LocalConfig{Profile: "local", ListenOn: addr, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1}
	rates := new(countedRates)
	server, err := peer.NewTLSServer(c.Server(), peerFiles(dir, "server"), []string{"quotes.test"}, func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, rates)
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(runCtx)
	}()
	p := &inProcessPeer{stop: stop, done: done, rates: rates}
	t.Cleanup(func() { p.wait(t) })
	return p
}

func requireUnavailable(t *testing.T, ch *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reply, err := ratesv1.NewRatesServiceClient(ch).GetRate(ctx, &ratesv1.GetRateRequest{Tier: new("priority")})
	if status.Code(err) != codes.Unavailable || reply != nil || rpcclient.Ready(ctx, ch) {
		t.Fatalf("expected unavailable peer and no rate, got %v, %v", reply, err)
	}
}

func TestProtectedPeer(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := mtls.Write(dir, "quotes.test"); err != nil {
		t.Fatal(err)
	}
	listener := listen(t)
	addr := listener.Addr().String()
	api := httptest.NewUnstartedServer(nil)
	c := service.LocalConfig{Profile: "local", ListenOn: api.Listener.Addr().String(), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 1}
	p := rpcclient.Target{Target: addr, TimeoutMillis: 1000}
	caller := rpcclient.Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes}
	dial := func(t *testing.T, files peer.TLS, name string) *grpc.ClientConn {
		t.Helper()
		conn, err := rpcclient.ConnectTLS("rates", caller, p, files, name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	files := peerFiles(dir, "quotes.test")
	conn := dial(t, files, "server.test")
	probes, err := web.New(web.LocalServer(c), http.NotFoundHandler(), web.WithReady(func(ctx context.Context) bool { return rpcclient.Ready(ctx, conn) }))
	if err != nil {
		t.Fatal(err)
	}
	api.Config.Handler = probes
	api.Start()
	t.Cleanup(api.Close)
	client := ratesv1.NewRatesServiceClient(conn)
	req := &ratesv1.GetRateRequest{Tier: new("priority")}
	available := func(t *testing.T) {
		t.Helper()
		awaitReady(t, c.ListenOn, 200)
		var remote grpcpeer.Peer
		reply, err := client.GetRate(t.Context(), req, grpc.Peer(&remote))
		info, ok := remote.AuthInfo.(credentials.TLSInfo)
		if err != nil || reply.GetTier() != "priority" || reply.GetRateBps() != 250 || !ok || info.State.Version != tls.VersionTLS13 {
			t.Fatalf("expected a typed rate over TLS 1.3, got %v, %v, version %x", reply, err, info.State.Version)
		}
	}

	plain := grpc.NewServer()
	rates := new(countedRates)
	ratesv1.RegisterRatesServiceServer(plain, rates)
	healthpb.RegisterHealthServer(plain, health.NewServer())
	plainDone := make(chan struct{})
	go func() {
		defer close(plainDone)
		_ = plain.Serve(listener)
	}()
	stopPlain := sync.OnceFunc(func() {
		plain.Stop()
		<-plainDone
	})
	t.Cleanup(stopPlain)
	awaitReady(t, c.ListenOn, 503)
	requireUnavailable(t, conn)
	stopPlain()
	if rates.calls.Load() != 0 {
		t.Fatal("client fell back to plaintext")
	}

	server := startProtectedRates(t, addr, dir)
	available(t)
	other := t.TempDir()
	if err := mtls.Write(other, "quotes.test"); err != nil {
		t.Fatal(err)
	}
	checkPeerRejections(t, addr, files, other, dial)

	stopIdle := pauseIdleClient(t, addr, files)
	server.wait(t)
	if n := server.rates.calls.Load(); n != 1 {
		t.Fatalf("want exactly one authorized lookup, got %d", n)
	}
	stopIdle()
	awaitReady(t, c.ListenOn, 503)
	requireUnavailable(t, conn)

	restarted := startProtectedRates(t, addr, dir)
	available(t)
	restarted.wait(t)
	if n := restarted.rates.calls.Load(); n != 1 {
		t.Fatalf("want exactly one lookup after restart, got %d", n)
	}
}

func pauseIdleClient(t *testing.T, addr string, files peer.TLS) func() {
	t.Helper()
	var paused atomic.Bool
	resume := make(chan struct{})
	idle, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(credentials.NewTLS(testClientTLS(t, files))), grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
		sock, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		return pausableClient{sock, &paused, resume}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		paused.Store(false)
		close(resume)
		_ = idle.Close()
	})
	t.Cleanup(stop)
	healthy, cancelHealthy := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancelHealthy()
	if _, err := healthpb.NewHealthClient(idle).Check(healthy, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	paused.Store(true)
	return stop
}

func testClientTLS(t *testing.T, files peer.TLS) *tls.Config {
	t.Helper()
	ca, err := os.ReadFile(files.CAFile)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid fixture trust")
	}
	pair, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{RootCAs: roots, ServerName: "server.test", Certificates: []tls.Certificate{pair}}
}

func checkPeerRejections(t *testing.T, addr string, files peer.TLS, other string, dial func(*testing.T, peer.TLS, string) *grpc.ClientConn) {
	t.Helper()
	requireUnavailable(t, dial(t, files, "other.test"))
	wrongClient := peerFiles(other, "quotes.test")
	wrongClient.CAFile = files.CAFile
	requireUnavailable(t, dial(t, wrongClient, "server.test"))
	wrongServer := files
	wrongServer.CAFile = peerFiles(other, "quotes.test").CAFile
	requireUnavailable(t, dial(t, wrongServer, "server.test"))
	checkInsecureClients(t, addr, files)
}

func checkInsecureClients(t *testing.T, addr string, files peer.TLS) {
	t.Helper()
	legacy := testClientTLS(t, files)
	legacy.MaxVersion = tls.VersionTLS12
	for _, tc := range []struct {
		name  string
		creds credentials.TransportCredentials
	}{
		{"plaintext", insecure.NewCredentials()},
		{"missingClient", credentials.NewTLS(&tls.Config{RootCAs: legacy.RootCAs, ServerName: "server.test"})},
		{"TLS12", credentials.NewTLS(legacy)},
	} {
		ch, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(tc.creds), grpc.WithNoProxy())
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		requireUnavailable(t, ch)
		_ = ch.Close()
	}
}

func TestRPCClientTrust(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, identity string
		version        uint16
	}{
		{"wildcard", "*.test", tls.VersionTLS13},
		{"legacy", "server.test", tls.VersionTLS12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := mtls.WriteServer(dir, tc.identity, time.Now(), "quotes.test"); err != nil {
				t.Fatal(err)
			}
			files := peerFiles(dir, "quotes.test")
			cfg := testClientTLS(t, files)
			pair, err := tls.LoadX509KeyPair(dir+"/server.pem", dir+"/server.key")
			if err != nil {
				t.Fatal(err)
			}
			l := listen(t)
			s := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
				MinVersion: tc.version, MaxVersion: tc.version, Certificates: []tls.Certificate{pair},
				ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: cfg.RootCAs,
			})))
			rates := new(countedRates)
			ratesv1.RegisterRatesServiceServer(s, rates)
			serveDone := make(chan struct{})
			go func() {
				defer close(serveDone)
				_ = s.Serve(l)
			}()
			defer func() {
				s.Stop()
				<-serveDone
			}()
			addr := l.Addr().String()
			control, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithNoProxy())
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if _, err := ratesv1.NewRatesServiceClient(control).GetRate(ctx, &ratesv1.GetRateRequest{Tier: new("priority")}, grpc.WaitForReady(true)); err != nil {
				t.Fatalf("ordinary TLS control failed: %v", err)
			}
			caller := rpcclient.Caller{ListenOn: address(t), TimeoutMillis: 1000, MaxBytes: 4096}
			conn, err := rpcclient.ConnectTLS("rates", caller, rpcclient.Target{Target: addr, TimeoutMillis: 500}, files, "server.test")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			requireUnavailable(t, conn)
			if rates.calls.Load() != 1 {
				t.Fatal("rejected client reached Rates")
			}
		})
	}
}
