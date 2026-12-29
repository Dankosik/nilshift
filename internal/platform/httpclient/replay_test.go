package httpclient_test

import (
	"bytes"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"example.com/backend/internal/platform/httpclient"
)

func TestHTTP2StalledUploadReleasesWriter(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	server := httptest.NewTestServer(t, nil)
	server.EnableHTTP2 = true
	server.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
		"h2": func(_ *http.Server, conn *tls.Conn, _ http.Handler) {
			if _, err := io.CopyN(io.Discard, conn, int64(len(http2.ClientPreface))); err != nil {
				t.Error(err)
				return
			}
			framer := http2.NewFramer(conn, conn)
			if err := framer.WriteSettings(http2.Setting{ID: http2.SettingInitialWindowSize, Val: 1 << 26}); err != nil {
				t.Error(err)
				return
			}
			if err := framer.WriteWindowUpdate(0, 1<<26); err != nil {
				t.Error(err)
				return
			}
			<-release
		},
	}
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), httpclient.Limits{Timeout: time.Second, MaxResponseBytes: 1024})
	wrote := make(chan error, 1)
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) { wrote <- info.Err },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader(strings.Repeat("x", 16<<20)))
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := c.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("stalled upload succeeded")
	}
	select {
	case err := <-wrote:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("expected a socket write timeout, got %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("HTTP/2 writer remained blocked after request cancellation")
	}
}

func TestHTTP1LostResponse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		control bool
		want    int32
	}{
		{"standard transport", "payload", true, 2},
		{"provider", "payload", false, 1},
		{"provider without body", "", false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts, writes atomic.Int32
			server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != 1 || r.ProtoMinor != 1 {
					t.Errorf("unexpected protocol %s", r.Proto)
				}
				if r.Method == http.MethodGet {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				body, err := io.ReadAll(r.Body)
				if r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "operation" || string(body) != tc.body || err != nil {
					t.Errorf("invalid POST: %s %q, %v", r.Method, body, err)
				}
				if posts.Add(1) == 1 {
					panic(http.ErrAbortHandler)
				}
				w.WriteHeader(http.StatusCreated)
			}))
			server.StartTLS()
			c := server.Client()
			c.Timeout = limits().Timeout
			if !tc.control {
				c = newClient(t, parseURL(t, server.URL), trust(server), limits())
			}
			warm, err := c.Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			warm.Body.Close()
			ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) {
					if writes.Load() == 0 && !info.Reused {
						t.Error("first POST missed the warm connection")
					}
				},
				WroteRequest: func(info httptrace.WroteRequestInfo) {
					writes.Add(1)
					if info.Err != nil {
						t.Errorf("write failed: %v", info.Err)
					}
				},
			})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Idempotency-Key", "operation")
			resp, err := c.Do(req)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode != http.StatusCreated {
					t.Fatalf("unexpected status %d", resp.StatusCode)
				}
			}
			if req.GetBody == nil {
				t.Error("caller lost GetBody")
			}
			if (err != nil) != (tc.want == 1) || posts.Load() != tc.want || writes.Load() != tc.want {
				t.Fatalf("writes %d, received POSTs %d, err %v", writes.Load(), posts.Load(), err)
			}
		})
	}
}

func TestHTTP2RefusedStream(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want int32
	}{
		{"provider", "payload", 1},
		{"provider without body", "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var streams, writes atomic.Int32
			server := httptest.NewTestServer(t, nil)
			server.EnableHTTP2 = true
			server.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
				"h2": func(_ *http.Server, conn *tls.Conn, _ http.Handler) {
					if err := refuseFirstStream(conn, tc.body, &streams); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
						t.Error(err)
					}
				},
			}
			server.StartTLS()
			c := newClient(t, parseURL(t, server.URL), trust(server), limits())
			ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
				WroteRequest: func(httptrace.WroteRequestInfo) { writes.Add(1) },
			})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := c.Do(req)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("unexpected status %d", resp.StatusCode)
				}
			}
			if (err != nil) != (tc.want == 1) || writes.Load() != tc.want || streams.Load() != tc.want {
				t.Fatalf("writes %d, received streams %d, err %v", writes.Load(), streams.Load(), err)
			}
		})
	}
}

func refuseFirstStream(conn *tls.Conn, payload string, streams *atomic.Int32) error {
	if err := conn.SetDeadline(time.Now().Add(limits().Timeout)); err != nil {
		return err
	}
	if _, err := io.CopyN(io.Discard, conn, int64(len(http2.ClientPreface))); err != nil {
		return err
	}
	framer := http2.NewFramer(conn, conn)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	if err := framer.WriteSettings(); err != nil {
		return err
	}
	var body strings.Builder
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return err
		}
		switch f := frame.(type) {
		case *http2.SettingsFrame:
			if !f.IsAck() {
				if err := framer.WriteSettingsAck(); err != nil {
					return err
				}
			}
			continue
		case *http2.MetaHeadersFrame:
			if f.PseudoValue("method") != http.MethodPost {
				return errors.New("expected HTTP/2 POST")
			}
			if !f.StreamEnded() {
				continue
			}
		case *http2.DataFrame:
			body.Write(f.Data())
			if !f.StreamEnded() {
				continue
			}
		default:
			continue
		}
		if body.String() != payload {
			return errors.New("incomplete HTTP/2 request")
		}
		body.Reset()
		id := frame.Header().StreamID
		if streams.Add(1) == 1 {
			if err := framer.WriteRSTStream(id, http2.ErrCodeRefusedStream); err != nil {
				return err
			}
			continue
		}
		var block bytes.Buffer
		if err := hpack.NewEncoder(&block).WriteField(hpack.HeaderField{Name: ":status", Value: "200"}); err != nil {
			return err
		}
		return framer.WriteHeaders(http2.HeadersFrameParam{StreamID: id, BlockFragment: block.Bytes(), EndHeaders: true, EndStream: true})
	}
}
