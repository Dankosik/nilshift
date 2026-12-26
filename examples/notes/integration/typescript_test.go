//go:build integration && typescript

package main_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestTypeScriptClient(t *testing.T) {
	s := newSite(t)
	t.Run("recover", func(t *testing.T) { s.editTogether(t, 42, false) })
	t.Run("revoked", func(t *testing.T) { s.editTogether(t, 43, true) })
}

func (s *site) editTogether(t *testing.T, id int, revoke bool) {
	s.exec(t, "INSERT INTO app.note(space_id,id,title,revision) VALUES(1,$1,'Draft',7)", id)
	a, b := s.serve(t), s.serve(t)
	var dropped atomic.Pointer[string]
	first, firstPosts := s.forward(t, a, &dropped)
	second, secondPosts := s.forward(t, b, nil)
	s.history(t, id, 7, "Draft")

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "edit-together.ts", first, second, strconv.Itoa(id))
	cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
	cmd.Env = append(os.Environ(), "NODE_EXTRA_CA_CERTS="+s.caFile)
	in, err := cmd.StdinPipe()
	check(t, err)
	out, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	send := func(line string) {
		t.Helper()
		_, err := fmt.Fprintln(in, line)
		check(t, err)
	}
	lines := bufio.NewScanner(out)
	await := func(stage string, posts int32) {
		t.Helper()
		if !lines.Scan() || lines.Text() != stage {
			t.Fatalf("Notes client failed before %s", stage)
		}
		if firstPosts.Load() != 1 || secondPosts.Load() != posts {
			t.Fatalf("%s: unexpected POST count across replicas", stage)
		}
	}
	alice := s.issuer.Access(t, "alice", "session", "notes-api")
	send(alice)
	send(s.issuer.Access(t, "bob", "session", "notes-api"))
	await("lost", 0)
	key := dropped.Load()
	if key == nil || *key == "" {
		t.Fatal("first save did not reach the HTTP 200 disconnect")
	}
	s.history(t, id, 8, "Accepted", 7)
	check(t, a.Stop())
	send("submit")
	await("conflict", 1)
	s.history(t, id, 8, "Accepted", 7)
	send("review")
	await("saved", 2)
	s.history(t, id, 9, "Done", 7, 8)
	if revoke {
		s.exec(t, "UPDATE app.space_member SET can_edit=false WHERE space_id=1 AND actor=7")
		send("revoked")
	} else {
		send("recover")
	}
	check(t, in.Close())
	await("finished", 3)
	check(t, cmd.Wait())
	if revoke {
		s.expect(t, b, call{
			method: "POST", path: "/v2/notes/" + strconv.Itoa(id) + "/rename", token: alice,
			key: *key, body: `{"expected":"8","title":"Accepted"}`,
		}, 403, "forbidden")
	}
	restarted := s.serve(t)
	s.expect(t, restarted, call{method: "GET", path: "/v2/notes/" + strconv.Itoa(id), token: alice}, 200, `{"revision":"9","title":"Done"}`)
	s.history(t, id, 9, "Done", 7, 8)
}

func (s *site) history(t *testing.T, id, revision int, title string, actors ...int64) {
	t.Helper()
	var current bool
	var saved []int64
	check(t, s.admin.QueryRow(t.Context(), `SELECT title=$2 AND revision=$3,
		ARRAY(SELECT actor FROM app.edit WHERE space_id=1 AND note_id=$1 ORDER BY expected)
		FROM app.note WHERE space_id=1 AND id=$1`, id, title, revision).Scan(&current, &saved))
	if !current || !slices.Equal(saved, actors) {
		t.Fatalf("expected revision %d with %d receipts in editor order", revision, len(actors))
	}
}

func (s *site) forward(t *testing.T, target replica, dropped *atomic.Pointer[string]) (string, *atomic.Int32) {
	t.Helper()
	dest, err := url.Parse(target.url)
	check(t, err)
	cert, err := tls.LoadX509KeyPair(s.config.TLS.CertFile, s.config.TLS.KeyFile)
	check(t, err)
	var posts atomic.Int32
	server := httptest.NewUnstartedServer(&httputil.ReverseProxy{
		Transport: s.client.Transport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(dest)
			if req.In.Method == http.MethodPost {
				posts.Add(1)
			}
		},
		ModifyResponse: func(r *http.Response) error {
			if dropped != nil && r.Request.Method == http.MethodPost && r.StatusCode == http.StatusOK {
				_ = r.Body.Close()
				dropped.Store(new(r.Request.Header.Get("Idempotency-Key")))
				panic(http.ErrAbortHandler)
			}
			return nil
		},
	})
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL, &posts
}
