package proc_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestServerStartupCause(t *testing.T) {
	cfgErr := configerr.New("api").Field("ListenOn", configerr.Invalid)
	for _, tc := range []struct {
		name   string
		err    error
		want   string
		wantOK bool
	}{
		{"config_precedes_listen_and_assembly", errors.Join(service.ErrListen, proc.ErrAssembly, cfgErr), "configuration_invalid component=api field=ListenOn reason=invalid", true},
		{"listen_precedes_assembly_and_canceled", errors.Join(context.Canceled, proc.ErrAssembly, service.ErrListen), "listen_failed", true},
		{"trust_precedes_assembly", errors.Join(proc.ErrAssembly, service.ErrTrust), "trust_unavailable", true},
		{"assembly_precedes_registration_and_canceled", errors.Join(context.Canceled, proc.ErrRegistration, proc.ErrAssembly), "assembly_failed", true},
		{"registration_precedes_deadline", errors.Join(context.DeadlineExceeded, proc.ErrRegistration), proc.ErrRegistration.Error(), true},
		{"canceled_precedes_deadline", errors.Join(context.DeadlineExceeded, context.Canceled), "startup_canceled", true},
		{"deadline", context.DeadlineExceeded, "startup_timeout", true},
		{"unknown", errors.New("private-canary"), "", false},
		{"nil", nil, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := proc.ServerStartupCause(tc.err)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("ServerStartupCause(%v) = (%q, %t), want (%q, %t)", tc.err, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}
