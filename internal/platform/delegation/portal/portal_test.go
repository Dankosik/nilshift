package portal_test

import (
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/delegation/portal"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestPortalEnforcesOwnerBudgetBeforeReadingCredentials(t *testing.T) {
	writes := budget.DefaultWrite()
	writes.MinimumRequest = 900 * time.Millisecond
	p := portal.Portal[grpc.ClientConnInterface]{
		Writes:    writes,
		NewClient: func(conn grpc.ClientConnInterface) grpc.ClientConnInterface { return conn },
		Routes: func(*unary.Target[grpc.ClientConnInterface], int64) (func(web.RegisterRoute), map[string]web.RoutePolicy) {
			t.Fatal("mounted without exchange credentials")
			return nil, nil
		},
	}
	cfg := bearerhttp.Config{Server: service.Server{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000,
	}}
	for _, tc := range []struct {
		http, rpc int64
		field     string
		reason    configerr.Reason
	}{
		{1000, 900, "TimeoutMillis", configerr.Conflict},
		{950, 901, "TimeoutMillis", configerr.OutOfRange},
		{951, 901, "ClientSecretFile", configerr.Required},
		{1000, 950, "ClientSecretFile", configerr.Required},
		{1000, 951, "TimeoutMillis", configerr.OutOfRange},
	} {
		c := cfg
		c.Server.TimeoutMillis = tc.http
		endpoint := portal.Endpoint{Peer: service.Peer{Target: "127.0.0.1:8444", TimeoutMillis: tc.rpc}}
		err := p.Run(t.Context(), c, portal.ExchangeConfig{}, endpoint)
		if detail, ok := configerr.Details(err); !ok || detail.Field != tc.field || detail.Reason != string(tc.reason) {
			t.Fatalf("HTTP %dms, RPC %dms: %v, want %s %s", tc.http, tc.rpc, err, tc.field, tc.reason)
		}
	}
	cfg.Server.MaxConcurrent = 0
	endpoint := portal.Endpoint{Peer: service.Peer{Target: "127.0.0.1:8444", TimeoutMillis: 901}}
	if detail, ok := configerr.Details(p.Run(t.Context(), cfg, portal.ExchangeConfig{}, endpoint)); !ok || detail.Field != "MaxConcurrent" {
		t.Fatalf("invalid server reached credentials: %+v", detail)
	}
}
