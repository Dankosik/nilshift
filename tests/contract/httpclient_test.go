package contract_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/httpclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
)

type rateEndpoint struct {
	base   string
	client *http.Client
}

func newRateEndpoint(t *testing.T, server *httptest.Server) rateEndpoint {
	t.Helper()
	base, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client, err := httpclient.New(*base, roots, httpclient.Limits{
		Timeout: 5 * time.Second, MaxResponseHeaderBytes: 4096, MaxResponseBytes: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	return rateEndpoint{base: base.String(), client: client}
}

var (
	errRateUnavailable = errors.New("rate service unavailable")
	errRateStatus      = errors.New("unexpected rate status")
	errInvalidRate     = errors.New("invalid rate response")
)

func (e rateEndpoint) read(ctx context.Context, zone, postalCode string) (int64, error) {
	target := e.base + "/rates/" + url.PathEscape(zone) + "?postal=" + url.QueryEscape(postalCode)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	if err != nil {
		return 0, errRateUnavailable
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return 0, cmp.Or(ctx.Err(), errRateUnavailable)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, cmp.Or(ctx.Err(), errRateUnavailable)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, errRateStatus
	}
	var rate struct {
		Cents *int64 `json:"cents"`
	}
	if json.Unmarshal(data, &rate) != nil || rate.Cents == nil || *rate.Cents < 0 {
		return 0, errInvalidRate
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return *rate.Cents, nil
}

func TestDirectRateResponse(t *testing.T) {
	const valid = `{"cents":425}`
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		want    int64
		wantErr error
	}{
		{"complete", http.StatusOK, valid, 425, nil},
		{"free", http.StatusOK, `{"cents":0}`, 0, nil},
		{"negative", http.StatusOK, `{"cents":-1}`, 0, errInvalidRate},
		{"refused", http.StatusForbidden, valid, 0, errRateStatus},
		{"broken tail", http.StatusOK, valid + "{", 0, errInvalidRate},
		{"missing amount", http.StatusOK, "{}", 0, errInvalidRate},
		{"over limit", http.StatusOK, valid + strings.Repeat(" ", 128), 0, errRateUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			server.StartTLS()
			rates := newRateEndpoint(t, server)
			defer rates.client.CloseIdleConnections()
			got, err := rates.read(t.Context(), "west", "12345")
			if got != tc.want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("rate = %d, %v, want %d, %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestDirectRateBudget(t *testing.T) {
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
	defer rates.client.CloseIdleConnections()

	lookup := func(parent context.Context, want error) {
		t.Helper()
		ctx, cancel := budget.OperationContext(parent, 500*time.Millisecond)
		defer cancel()
		if got, err := rates.read(ctx, "west", "12345"); got != 0 || !errors.Is(err, want) {
			t.Fatalf("rate = %d, %v, want 0, %v", got, err, want)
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

func TestDirectRateCanceledAtEndOfBody(t *testing.T) {
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"cents":425}`)
	}))
	server.StartTLS()
	rates := newRateEndpoint(t, server)
	defer rates.client.CloseIdleConnections()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		PutIdleConn: func(error) { cancel() },
	})
	if got, err := rates.read(ctx, "west", "12345"); got != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("rate at cancellation = %d, %v", got, err)
	}
}

func TestDirectRateHTTP2Cancellation(t *testing.T) {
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
	defer rates.client.CloseIdleConnections()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	result := make(chan error, 1)
	wg.Go(func() {
		_, err := rates.read(first, "slow", "12345")
		result <- err
	})
	select {
	case err := <-result:
		t.Fatalf("first request ended before sibling: %v", err)
	case addr := <-arrivals:
		got, err := rates.read(t.Context(), "fast", "12345")
		if got != 425 || err != nil {
			t.Fatalf("sibling rate = %d, %v", got, err)
		}
		if addr != <-arrivals {
			t.Fatal("requests used separate connections")
		}
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("first request = %v, want cancellation", err)
	}
}

func TestDirectRateDiagnostics(t *testing.T) {
	type input struct{ zone, postal string }
	received := make(chan input, 2)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /rates/{zone}", func(_ http.ResponseWriter, r *http.Request) {
		received <- input{r.PathValue("zone"), r.URL.Query().Get("postal")}
		panic(http.ErrAbortHandler)
	})
	server := httptest.NewTestServer(t, mux)
	server.StartTLS()
	rates := newRateEndpoint(t, server)
	defer rates.client.CloseIdleConnections()
	for _, in := range []input{{"zone-91d6", "postal-16ef"}, {"zone-a2f4", "postal-f4aa"}} {
		got, err := rates.read(t.Context(), in.zone, in.postal)
		if got != 0 || !errors.Is(err, errRateUnavailable) {
			t.Fatalf("lost response = %d, %v", got, err)
		}
		select {
		case seen := <-received:
			if seen != in {
				t.Fatal("wrong path or query at provider")
			}
		default:
			t.Fatal("failed before reaching provider")
		}
		var logs bytes.Buffer
		service.NewLogger(&logs).WarnContext(t.Context(), "rate lookup failed", "cause", err)
		for _, private := range []string{in.zone, in.postal, server.URL} {
			if strings.Contains(err.Error(), private) || strings.Contains(logs.String(), private) {
				t.Fatal("private rate request in diagnostics")
			}
		}
		if !strings.Contains(logs.String(), `"cause":"rate service unavailable"`) {
			t.Fatal("missing failure category")
		}
	}
}

func TestDirectRateAssembly(t *testing.T) {
	failed := errors.New("later assembly failed")
	for name, outcome := range map[string]error{
		"shutdown": nil, "startup failure": failed, "registration rejected": proc.ErrRegistration,
	} {
		t.Run(name, func(t *testing.T) {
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
			warm := func(rates rateEndpoint) {
				t.Helper()
				if _, err := rates.read(t.Context(), "west", "12345"); err != nil {
					t.Fatal(err)
				}
			}
			resources, err := proc.Assemble(func(scope *proc.Scope) error {
				rates := newRateEndpoint(t, server)
				if errors.Is(outcome, proc.ErrRegistration) {
					warm(rates)
					scope = nil
				}
				if err := scope.OnClose(func(context.Context) error { rates.client.CloseIdleConnections(); return nil }); err != nil {
					rates.client.CloseIdleConnections()
					return err
				}
				warm(rates)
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
