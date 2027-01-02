package contract_test

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web/providerhttp"
)

func rateConfig(t *testing.T, server *httptest.Server) providerhttp.Config {
	t.Helper()
	ca := filepath.Join(t.TempDir(), "rates.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return providerhttp.Config{BaseURL: server.URL, CAFile: ca, TimeoutMillis: 5000, MaxResponseBytes: 128}
}

func newRateEndpoint(t *testing.T, server *httptest.Server) *providerhttp.Endpoint {
	t.Helper()
	cfg := rateConfig(t, server)
	var upstream *providerhttp.Endpoint
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		upstream, err = providerhttp.Attach(life, cfg, configerr.New("rates"))
		return err
	})
	t.Cleanup(func() {
		if err := resources.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return upstream
}

func readRate(ctx context.Context, upstream *providerhttp.Endpoint, path string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL().String()+path, http.NoBody)
	if err != nil {
		return 0, nil, err
	}
	return upstream.Read(req)
}

func TestDirectRateBudget(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `{"cents":425}`)
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		<-r.Context().Done()
	}))
	server.StartTLS()
	rates := newRateEndpoint(t, server)

	lookup := func(parent context.Context, want error) {
		t.Helper()
		ctx, cancel := budget.OperationContext(parent, 120*time.Millisecond)
		defer cancel()
		if status, body, err := readRate(ctx, rates, "/rates/west"); status != 0 || body != nil || !errors.Is(err, want) {
			t.Fatalf("rate = (%d, %q, %v), want (0, nil, %v)", status, body, err, want)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	lookup(canceled, context.Canceled)
	tight, stop := context.WithTimeout(t.Context(), budget.CallerReserve/2)
	defer stop()
	lookup(tight, context.DeadlineExceeded)
	if calls.Load() != 0 {
		t.Fatal("sent a request without a budget")
	}

	var received atomic.Bool
	parent, finish := context.WithTimeout(t.Context(), 3*time.Second)
	defer finish()
	lookup(httptrace.WithClientTrace(parent, &httptrace.ClientTrace{
		GotFirstResponseByte: func() { received.Store(true) },
	}), context.DeadlineExceeded)
	if calls.Load() != 1 || !received.Load() {
		t.Fatal("deadline did not interrupt a response in progress")
	}
	if err := parent.Err(); err != nil {
		t.Fatalf("no time left for the caller: %v", err)
	}
}

func TestDirectRateHTTP2Cancellation(t *testing.T) {
	t.Parallel()
	first, cancel := context.WithCancel(t.Context())
	arrivals := make(chan string, 2)
	stopped := make(chan struct{})
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.TLS.NegotiatedProtocol != "h2" {
			t.Errorf("negotiated %s", r.Proto)
		}
		arrivals <- r.RemoteAddr
		if r.URL.Path == "/rates/slow" {
			<-r.Context().Done()
			close(stopped)
			return
		}
		cancel()
		select {
		case <-stopped:
			_, _ = io.WriteString(w, `{"cents":425}`)
		case <-r.Context().Done():
			t.Error("sibling stream canceled")
		}
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	rates := newRateEndpoint(t, server)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	result := make(chan error, 1)
	wg.Go(func() {
		_, _, err := readRate(first, rates, "/rates/slow")
		result <- err
	})
	select {
	case err := <-result:
		t.Fatalf("first request ended before sibling: %v", err)
	case addr := <-arrivals:
		status, body, err := readRate(t.Context(), rates, "/rates/fast")
		if status != http.StatusOK || string(body) != `{"cents":425}` || err != nil {
			t.Fatalf("sibling rate = (%d, %q, %v)", status, body, err)
		}
		if addr != <-arrivals {
			t.Fatal("requests used separate connections")
		}
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("first request = %v, want cancellation", err)
	}
}

func TestDirectRateAssembly(t *testing.T) {
	t.Parallel()
	failed := errors.New("later assembly failed")
	for name, outcome := range map[string]error{
		"shutdown": nil, "startup failure": failed,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			closed := make(chan struct{})
			server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, `{"cents":425}`)
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateClosed {
					close(closed)
				}
			}
			server.StartTLS()
			cfg := rateConfig(t, server)
			resources, err := proc.Assemble(func(scope *proc.Scope) error {
				upstream, err := providerhttp.Attach(scope, cfg, configerr.New("rates"))
				if err != nil {
					return err
				}
				if status, _, err := readRate(t.Context(), upstream, "/rates/west"); err != nil || status != http.StatusOK {
					return err
				}
				select {
				case <-closed:
					t.Fatal("connection already closed before cleanup")
				default:
				}
				return outcome
			})
			if err := resources.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !errors.Is(err, outcome) {
				t.Fatalf("assembly = %v, want %v", err, outcome)
			}
			select {
			case <-closed:
			case <-time.After(3 * time.Second):
				t.Fatal("process left the idle connection open")
			}
		})
	}
}
