//go:build integration

package integration_test

import (
	"bufio"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func (r *replica) slowDownload(t *testing.T) {
	body := probe.Marker + strings.Repeat("x", (1<<20)-len(probe.Marker))
	sum := sha256.Sum256([]byte(body))
	metadata := fmt.Sprintf(`{"filename":"slow.bin","size":1048576,"sha256":%q}`, base64.StdEncoding.EncodeToString(sum[:]))
	first := r.send(t, r.post(t, "author", r.ticket, uuid.New().String(), metadata), 201, "")
	var created api.Created
	check(t, json.Unmarshal(first.Body, &created))
	r.send(t, r.put(t, created.UploadID, body), 204, "")
	path := r.publish(t, created.UploadID)
	budget := time.Duration(r.config.ShutdownWaitMillis) * time.Millisecond
	for _, interrupt := range []bool{true, false} {
		req := r.request(t, "staff", http.MethodGet, path, "")
		req.Close = true
		transport, ok := r.client.Transport.(*http.Transport)
		if !ok {
			t.Fatal("missing TLS transport")
		}
		d := tls.Dialer{Config: transport.TLSClientConfig}
		conn, err := d.DialContext(t.Context(), "tcp", req.URL.Host)
		check(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		check(t, conn.SetDeadline(time.Now().Add(2*budget)))
		secure, ok := conn.(*tls.Conn)
		if !ok {
			t.Fatal("expected TLS")
		}
		tcp, ok := secure.NetConn().(*net.TCPConn)
		if !ok {
			t.Fatal("expected TCP")
		}
		check(t, tcp.SetReadBuffer(8192))
		check(t, req.Write(conn))
		reader := bufio.NewReader(conn)
		res, err := http.ReadResponse(reader, req)
		check(t, err)
		t.Cleanup(func() { _ = res.Body.Close() })
		if res.StatusCode != http.StatusOK || res.ContentLength != int64(len(body)) {
			t.Fatalf("download: %d length %d", res.StatusCode, res.ContentLength)
		}
		prefix := make([]byte, 1024)
		_, err = io.ReadFull(res.Body, prefix)
		check(t, err)
		if string(prefix) != body[:len(prefix)] {
			t.Fatal("wrong download prefix")
		}
		start := time.Now()
		if interrupt {
			check(t, tcp.SetLinger(0))
			check(t, tcp.Close())
			r.send(t, r.request(t, "author", http.MethodGet, "/v1/uploads/"+created.UploadID, ""), 200, "")
			t.Logf("client reset after %d/%d bytes, status request completed in %v", len(prefix), len(body), time.Since(start))
			continue
		}
		check(t, r.Stop())
		elapsed := time.Since(start)
		rest, readErr := io.ReadAll(io.LimitReader(res.Body, int64(len(body))))
		n := len(prefix) + len(rest)
		t.Logf("stalled after %d bytes, shutdown %v of %v, client %d/%d bytes, unexpected EOF %t, failed writes %d",
			len(prefix), elapsed, budget, n, len(body), errors.Is(readErr, io.ErrUnexpectedEOF), strings.Count(r.Output(), `"write_failed":true`))
		if elapsed > budget+500*time.Millisecond || !strings.HasPrefix(body[len(prefix):], string(rest)) || (n == len(body)) != (readErr == nil) {
			t.Fatal("unbounded drain, extra response or undetected truncation")
		}
		if _, err := reader.ReadByte(); err == nil || strings.Contains(r.Output(), "http_transport_error") {
			t.Fatal("unexpected response after download")
		}
		pgtest.AwaitSQL(t, r.admin, 2*time.Second, 10*time.Millisecond,
			"SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='attachments_app')")
	}
}
