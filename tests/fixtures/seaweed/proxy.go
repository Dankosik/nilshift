//go:build integration

package seaweed

import (
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/probe"
)

type Proxy struct {
	Endpoint, CAFile string
	Offline          atomic.Bool
	Requests         atomic.Int64
	Logs             probe.SyncBuffer
}

func (s *Server) Proxy(t testing.TB, after func(*http.Response) error) *Proxy {
	t.Helper()
	return s.ProxyBefore(t, nil, after)
}

func (s *Server) ProxyBefore(t testing.TB, before func(*http.Request), after func(*http.Response) error) *Proxy {
	t.Helper()
	target, err := url.Parse(s.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{CAFile: filepath.Join(dir, "ca.pem")}
	forward := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = r.In.Host
		},
		Transport:      s.http.Transport,
		ModifyResponse: after,
		ErrorLog:       log.New(io.Discard, "", 0),
		ErrorHandler: func(http.ResponseWriter, *http.Request, error) {
			panic(http.ErrAbortHandler)
		},
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.Requests.Add(1)
		start := time.Now()
		if p.Offline.Load() {
			_, _ = fmt.Fprintln(&p.Logs, r.Method, "offline")
			panic(http.ErrAbortHandler)
		}
		defer func() { _, _ = fmt.Fprintln(&p.Logs, r.Method, time.Since(start)) }()
		if before != nil {
			before(r)
		}
		forward.ServeHTTP(w, r)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	server.Config.ErrorLog = forward.ErrorLog
	server.StartTLS()
	t.Cleanup(server.Close)
	p.Endpoint = server.URL
	return p
}
