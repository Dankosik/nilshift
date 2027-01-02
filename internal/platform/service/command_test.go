package service

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
)

func TestStartupCause(t *testing.T) {
	listenErr := ListenerFailure(ErrListen, errors.New("private listener cause"))
	trustErr := ListenerFailure(ErrTrust, errors.New("private trust cause"))
	configErr := configerr.New("server").Field("ListenOn", configerr.Invalid)
	for _, tc := range []struct {
		name   string
		err    error
		want   string
		wantOK bool
	}{
		{"config_precedes_listen", errors.Join(listenErr, configErr), "configuration_invalid component=server field=ListenOn reason=invalid", true},
		{"config_precedes_trust", errors.Join(trustErr, configErr), "configuration_invalid component=server field=ListenOn reason=invalid", true},
		{"assembly_precedes_config", errors.Join(configErr, configerr.ErrAssembly), "assembly_invalid", true},
		{"listen_precedes_trust", errors.Join(trustErr, listenErr), "listen_failed", true},
		{"listen_precedes_canceled", errors.Join(context.Canceled, listenErr), "listen_failed", true},
		{"trust_precedes_canceled", errors.Join(context.Canceled, trustErr), "trust_unavailable", true},
		{"canceled_precedes_deadline", errors.Join(context.DeadlineExceeded, context.Canceled), "startup_canceled", true},
		{"deadline", context.DeadlineExceeded, "startup_timeout", true},
		{"unknown", errors.New("private startup cause"), "", false},
		{"nil", nil, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := StartupCause(tc.err)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("StartupCause(%v) = (%q, %t), want (%q, %t)", tc.err, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}
