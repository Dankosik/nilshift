package service

import (
	"math"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/configerr"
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
	p.TimeoutMillis++
	if p.ValidateCaller(c) == nil {
		t.Error("accepted insufficient caller reserve")
	}
}

func TestPeerValidateTarget(t *testing.T) {
	for _, valid := range []Peer{
		{Target: "127.0.0.1:8443", TimeoutMillis: 25},
		{Target: "[::1]:8443", TimeoutMillis: 500},
		{Target: "peer.internal:443", TimeoutMillis: maxDurationMillis},
	} {
		if err := valid.ValidateTarget(); err != nil {
			t.Errorf("ValidateTarget(%+v) = %v, want nil", valid, err)
		}
	}
	for _, tc := range []struct {
		name   string
		peer   Peer
		field  string
		reason string
	}{
		{"empty_target", Peer{Target: "", TimeoutMillis: 25}, "Target", "invalid"},
		{"wildcard_target", Peer{Target: "0.0.0.0:8443", TimeoutMillis: 25}, "Target", "invalid"},
		{"leading_zero_port", Peer{Target: "peer.internal:0443", TimeoutMillis: 25}, "Target", "invalid"},
		{"negative_timeout", Peer{Target: "peer.internal:443", TimeoutMillis: -1}, "TimeoutMillis", "out_of_range"},
		{"zero_timeout", Peer{Target: "peer.internal:443", TimeoutMillis: 0}, "TimeoutMillis", "out_of_range"},
		{"below_floor_timeout", Peer{Target: "peer.internal:443", TimeoutMillis: 24}, "TimeoutMillis", "out_of_range"},
		{"overflow_timeout", Peer{Target: "peer.internal:443", TimeoutMillis: maxDurationMillis + 1}, "TimeoutMillis", "out_of_range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.peer.ValidateTarget()
			d, ok := configerr.Details(err)
			if !ok || d.Component != "peer" || d.Field != tc.field || d.Reason != tc.reason {
				t.Fatalf("ValidateTarget(%+v) = (%v, %+v), want component=peer field=%s reason=%s", tc.peer, err, d, tc.field, tc.reason)
			}
		})
	}
}

func TestPeerTargetConflicts(t *testing.T) {
	for _, tc := range []struct{ listen, target, reason string }{
		{"127.0.0.1:443", "127.0.0.1:443", "conflict"},
		{"127.0.0.1:443", "127.0.0.1:8443", ""},
		{"127.0.0.1:443", "localhost:443", "conflict"},
		{"127.0.0.1:443", "localhost:8443", ""},
		{"127.0.0.1:443", "[::1]:443", ""},
		{"[::1]:443", "[::1]:443", "conflict"},
		{"[::1]:443", "localhost:443", "conflict"},
		{"[::1]:443", "127.0.0.1:443", ""},
		{"0.0.0.0:443", "127.0.0.1:443", "conflict"},
		{"0.0.0.0:443", "[::1]:443", "conflict"},
		{"0.0.0.0:443", "localhost:443", "conflict"},
		{"0.0.0.0:443", "127.0.0.1:8443", ""},
		{"0.0.0.0:443", "10.0.0.2:443", ""},
		{"0.0.0.0:443", "peer.internal:443", ""},
		{"[::]:443", "127.0.0.1:443", "conflict"},
		{"[::]:443", "[::1]:443", "conflict"},
		{"[::]:443", "localhost:443", "conflict"},
		{"[::]:443", "[2001:db8::1]:443", ""},
		{"[::]:443", "peer.internal:443", ""},
		{"10.0.0.1:443", "10.0.0.1:443", "conflict"},
		{"10.0.0.1:443", "10.0.0.2:443", ""},
		{"10.0.0.1:443", "localhost:443", ""},
		{"10.0.0.1:443", "127.0.0.1:443", ""},
		{"[2001:db8::1]:443", "[2001:db8::1]:443", "conflict"},
		{"[2001:db8::1]:443", "localhost:443", ""},
		{"0.0.0.0:443", "0.0.0.0:8443", "invalid"},
		{"0.0.0.0:443", "peer.internal:0443", "invalid"},
	} {
		caller := Caller{ListenOn: tc.listen, TimeoutMillis: 3000, MaxBytes: 4096}
		peer := Peer{Target: tc.target, TimeoutMillis: 2000}
		err := peer.ValidateCaller(caller)
		if tc.reason == "" {
			if err != nil {
				t.Errorf("listener %s, target %s: %v", tc.listen, tc.target, err)
			}
			continue
		}
		d, ok := configerr.Details(err)
		if !ok || d.Component != "peer" || d.Field != "Target" || d.Reason != tc.reason {
			t.Errorf("listener %s, target %s: got %v, want reason %q", tc.listen, tc.target, err, tc.reason)
		}
	}
}
