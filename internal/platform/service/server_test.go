package service

import (
	"math"
	"testing"
	"time"
)

func TestServerValidate(t *testing.T) {
	c := Server{ListenOn: "0.0.0.0:443", TimeoutMillis: 5000, ShutdownWaitMillis: 7000, MaxBytes: 512, MaxConcurrent: 8}
	for _, address := range []string{"0.0.0.0:443", "127.0.0.1:1", "[::]:443", "[2001:db8::1]:65535"} {
		server := c
		server.ListenOn = address
		if err := server.Validate(); err != nil {
			t.Errorf("%s: %v", address, err)
		}
	}
	for name, invalidate := range map[string]func(*Server){
		"implicit wildcard": func(c *Server) { c.ListenOn = ":443" },
		"hostname":          func(c *Server) { c.ListenOn = "example.org:443" },
		"port zero":         func(c *Server) { c.ListenOn = "[::1]:0" },
		"scope":             func(c *Server) { c.ListenOn = "[::1%lo0]:443" },
		"invalid operation": func(c *Server) { c.TimeoutMillis = math.MaxInt64 },
		"short operation":   func(c *Server) { c.TimeoutMillis = 99 },
		"negative shutdown": func(c *Server) { c.ShutdownWaitMillis = math.MinInt64 },
		"shutdown overflow": func(c *Server) { c.ShutdownWaitMillis = time.Duration(math.MaxInt64).Milliseconds() + 1 },
		"short drain":       func(c *Server) { c.ShutdownWaitMillis-- },
	} {
		server := c
		invalidate(&server)
		if server.Validate() == nil {
			t.Errorf("accepted %s", name)
		}
	}
	c.ShutdownWaitMillis = 2000
	if err := c.Validate(); err == nil || err.Error() != "configuration_invalid component=server field=TimeoutMillis reason=conflict" {
		t.Errorf("shutdown budget leaves no request time: %v", err)
	}
}

func TestCallerMustLeaveRoomForShutdown(t *testing.T) {
	server := Server{
		ListenOn: "0.0.0.0:443", MaxConcurrent: 1, MaxBytes: 512,
		ShutdownWaitMillis: time.Duration(math.MaxInt64).Milliseconds(),
		TimeoutMillis:      (time.Duration(math.MaxInt64) - 2*time.Second).Milliseconds(),
	}
	peer := Peer{Target: "peer.internal:443", TimeoutMillis: 100}
	if err := server.Validate(); err != nil {
		t.Fatalf("largest representable shutdown budget: %v", err)
	}
	caller := server.Caller()
	if err := peer.ValidateCaller(caller); err != nil {
		t.Fatalf("valid server rejected as caller: %v", err)
	}
	caller.TimeoutMillis++
	if peer.ValidateCaller(caller) == nil {
		t.Error("accepted a caller whose shutdown budget would overflow")
	}
}

func TestPeerValidateCaller(t *testing.T) {
	c := Caller{ListenOn: "0.0.0.0:443", TimeoutMillis: 5000, MaxBytes: 512}
	p := Peer{Target: "peer.internal:443", TimeoutMillis: 4950}
	if err := p.ValidateCaller(c); err != nil {
		t.Fatal(err)
	}
	loopback := c
	loopback.ListenOn = "127.0.0.1:443"
	if err := (Peer{Target: "localhost:443", TimeoutMillis: 100}).ValidateCaller(loopback); err == nil {
		t.Error("accepted localhost as a loopback self-target")
	}
	for _, target := range []string{"127.0.0.1:443", "localhost:443", "[::1]:443", "0.0.0.0:8443"} {
		peer := p
		peer.Target = target
		if peer.ValidateCaller(c) == nil {
			t.Errorf("accepted %s", target)
		}
	}
	p.TimeoutMillis++
	if p.ValidateCaller(c) == nil {
		t.Error("accepted insufficient caller reserve")
	}
}
