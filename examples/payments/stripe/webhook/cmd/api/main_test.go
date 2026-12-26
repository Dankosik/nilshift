package main

import (
	"errors"
	"fmt"
	"testing"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestFailureReason(t *testing.T) {
	config := configerr.New("stripe").Field("SecretFiles", configerr.Unreadable)
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "config_first", err: errors.Join(web.ErrServe, config), want: "configuration_invalid component=stripe field=SecretFiles reason=unreadable"},
		{name: "listen", err: web.ErrListen, want: "listen_failed"},
		{name: "serve", err: web.ErrServe, want: "serve_failed"},
		{name: "wrong_database", err: postgres.ErrTarget, want: "postgres_target"},
		{name: "unknown", err: errors.New("unknown failure"), want: "webhook_server_failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := fmt.Errorf("private-startup-canary: %w", tc.err)
			if got := failureReason(err); got != tc.want {
				t.Errorf("failureReason = %q, want %q", got, tc.want)
			}
		})
	}
}
