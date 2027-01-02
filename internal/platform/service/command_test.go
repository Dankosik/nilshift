package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

func TestLoadConfigRejectsNilContext(t *testing.T) {
	cfg, err := LoadConfig[limitConfig](nil, "service.yaml", nil) //nolint:staticcheck // SA1012: verify nil context fails closed
	if cfg != (limitConfig{}) || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("LoadConfig(nil) = (%+v, %v), want zero and ErrAssembly", cfg, err)
	}
}

func TestStartupFailureAndContextCausesStayDisjoint(t *testing.T) {
	for _, err := range []error{context.Canceled, context.DeadlineExceeded} {
		if got, ok := StartupFailureCause(err); ok {
			t.Errorf("StartupFailureCause(%v) = (%q, true), want false", err, got)
		}
		if got, ok := StartupContextCause(err); !ok || got == "" {
			t.Errorf("StartupContextCause(%v) = (%q, %t), want context cause", err, got, ok)
		}
	}
	for _, err := range []error{ErrListen, ErrTrust, configerr.ErrAssembly} {
		if got, ok := StartupFailureCause(err); !ok || got == "" {
			t.Errorf("StartupFailureCause(%v) = (%q, %t), want failure cause", err, got, ok)
		}
		if got, ok := StartupContextCause(err); ok {
			t.Errorf("StartupContextCause(%v) = (%q, true), want false", err, got)
		}
	}
}

func TestRunConfiguredHandlesNilCallbacksAndSuccess(t *testing.T) {
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 5\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	code := runConfigured[limitConfig](t.Context(), "api", "", nil, &out, nil, nil)
	if code != 1 || strings.TrimSpace(out.String()) != "api assembly_invalid" {
		t.Fatalf("nil run without config = (%d, %q), want (1, %q)", code, out.String(), "api assembly_invalid")
	}

	out.Reset()
	code = runConfigured[limitConfig](t.Context(), "api", file, nil, &out, nil, nil)
	if code != 1 || strings.TrimSpace(out.String()) != "api assembly_invalid" {
		t.Fatalf("nil run & failure = (%d, %q), want (1, %q)", code, out.String(), "api assembly_invalid")
	}

	out.Reset()
	var gotCfg limitConfig
	code = runConfigured(t.Context(), "api", "", []string{"-f", file}, &out, func(_ context.Context, cfg limitConfig) error {
		gotCfg = cfg
		return nil
	}, func(error) string { return "custom" })
	if code != 0 || gotCfg.Limit != 5 || out.Len() != 0 {
		t.Fatalf("success run = (%d, %+v, %q), want (0, Limit=5, empty)", code, gotCfg, out.String())
	}

	out.Reset()
	ran := false
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	code = runConfigured(t.Context(), "api", "", []string{"-f", missing}, &out, func(context.Context, limitConfig) error {
		ran = true
		return nil
	}, nil)
	if code != 1 || ran || strings.TrimSpace(out.String()) != "api configuration_invalid component=config reason=unreadable" {
		t.Fatalf("load failure = (%d, ran=%t, %q)", code, ran, out.String())
	}

	out.Reset()
	code = runConfigured(t.Context(), "api", file, nil, &out, func(context.Context, limitConfig) error {
		return errors.New("boom")
	}, func(error) string { return "custom_reason" })
	if code != 1 || strings.TrimSpace(out.String()) != "api custom_reason" {
		t.Fatalf("custom failure = (%d, %q), want (1, %q)", code, out.String(), "api custom_reason")
	}
}
