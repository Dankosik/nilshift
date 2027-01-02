package bearertest

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/tlsroots"
)

// LoopbackAddress reserves and immediately releases an ephemeral 127.0.0.1 TCP
// address for configuring test servers.
func LoopbackAddress(t testing.TB) string {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// ReadyClient starts run in a background goroutine, polls baseURL+"/readyz"
// over TLS 1.3 trusting caFile (SNI "server.test") until 200 OK, and asserts
// clean shutdown on t.Cleanup.
func ReadyClient(t *testing.T, caFile, baseURL string, run func(context.Context) error) *http.Client {
	t.Helper()
	roots, err := tlsroots.LoadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       2 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(client.CloseIdleConnections)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- run(t.Context())
	}()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Errorf("shutdown = %v", err)
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("server exited before ready: %v", err)
		default:
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/readyz", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return client
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready", baseURL)
	return nil
}
