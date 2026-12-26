package httpclient_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"
)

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
