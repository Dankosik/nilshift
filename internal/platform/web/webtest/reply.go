// Package webtest provides test-only HTTP helpers for exercising lost-reply
// and disconnect recovery over real loopback connections.
//
// May only be imported by tests and test support packages.
package webtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"
)

// LostReply holds the HTTP response produced by a handler before LoseReply
// severed the connection prior to transmitting the reply to the client.
type LostReply struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

// LoseReply executes req against handler over an ephemeral loopback server
// (TLS when req.URL.Scheme == "https"), allows handler to complete once into
// a recorder, and then panics with http.ErrAbortHandler so the client observes
// an abrupt io.EOF disconnect instead of receiving the HTTP response.
//
// Bounded to 5 s from req.Context(). Returns the handler's server-side
// LostReply once verified that handler ran exactly once and the client saw
// io.EOF.
func LoseReply(handler http.Handler, req *http.Request) (LostReply, error) {
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	var attempts atomic.Int32
	var completed *httptest.ResponseRecorder
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			completed = rec
		}
		panic(http.ErrAbortHandler)
	}))
	server.Config.ConnContext = func(parent context.Context, _ net.Conn) context.Context {
		connCtx, stop := context.WithCancel(parent)
		context.AfterFunc(ctx, stop)
		return connCtx
	}
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	r := req.Clone(ctx)
	if r.URL.Scheme == "https" {
		server.StartTLS()
	} else {
		r.URL.Scheme = "http"
		server.Start()
	}
	r.URL.Host = server.Listener.Addr().String()
	resp, err := server.Client().Transport.RoundTrip(r)
	server.Close()
	if resp != nil {
		_ = resp.Body.Close()
		return LostReply{}, fmt.Errorf("client received a response (HTTP %d)", resp.StatusCode)
	}
	if err := ctx.Err(); err != nil {
		return LostReply{}, err
	}
	if n := attempts.Load(); n != 1 {
		return LostReply{}, fmt.Errorf("handler called %d times, want one", n)
	}
	if completed == nil {
		return LostReply{}, errors.New("handler did not return normally")
	}
	if !errors.Is(err, io.EOF) {
		return LostReply{}, fmt.Errorf("unexpected disconnect error %T, want EOF", err)
	}
	result := completed.Result()
	_ = result.Body.Close()
	return LostReply{StatusCode: result.StatusCode, Header: result.Header, Body: completed.Body.Bytes()}, nil
}
