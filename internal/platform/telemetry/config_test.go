package telemetry_test

import (
	"errors"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/telemetry"
)

func TestConfigValidation(t *testing.T) {
	srv, caFile, _ := newTLSCollector(t, http.StatusOK)
	t.Chdir(t.TempDir())
	if err := os.Symlink(caFile, "system"); err != nil {
		t.Fatal(err)
	}
	endpoint := strings.TrimPrefix(srv.URL, "https://")
	valid := telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1}
	if err := valid.Validate(); err != nil {
		t.Fatalf("rejected valid config: %v", err)
	}
	settingsOnly := telemetry.Config{
		Enabled:     true,
		Endpoint:    endpoint,
		CAFile:      filepath.Join(t.TempDir(), "not-yet-mounted.pem"),
		SampleRatio: 0.5,
	}
	if err := settingsOnly.ValidateSettings(); err != nil {
		t.Fatalf("ValidateSettings() rejected valid syntax without disk CA file: %v", err)
	}
	for _, ca := range []string{"", "system"} {
		bad := settingsOnly
		bad.CAFile = ca
		if err := bad.ValidateSettings(); !errors.Is(err, telemetry.ErrConfig) || !strings.Contains(err.Error(), "CAFile") {
			t.Errorf("ValidateSettings(CAFile=%q) = %v, want ErrConfig identifying CAFile", ca, err)
		}
	}
	dir := t.TempDir()
	wrongType := valid
	wrongType.CAFile = dir
	err := wrongType.Validate()
	if diagnostic, ok := configerr.Diagnostic(err); !ok || diagnostic != "configuration_invalid component=telemetry field=CAFile reason=not_regular" ||
		!errors.Is(err, regfile.ErrNotRegular) || strings.Contains(err.Error(), dir) {
		t.Fatalf("unexpected CA directory diagnostic %q, err=%v", diagnostic, err)
	}
	if err := (telemetry.Config{}).Validate(); err != nil {
		t.Fatalf("rejected disabled config: %v", err)
	}
	badFile := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badFile, []byte("not pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		field string
		cfg   telemetry.Config
	}{
		{"Endpoint", telemetry.Config{Enabled: true, CAFile: caFile, SampleRatio: 1}},
		{"Endpoint", telemetry.Config{Enabled: true, Endpoint: srv.URL, CAFile: caFile, SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: "system", SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: filepath.Join(t.TempDir(), "none.pem"), SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: badFile, SampleRatio: 1}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 0}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: -0.5}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: math.NaN()}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: math.Inf(1)}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1.5}},
		{"ExportIntervalMillis", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 50}},
		{"ExportIntervalMillis", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 60001}},
	} {
		err := tc.cfg.Validate()
		if !errors.Is(err, telemetry.ErrConfig) || !strings.Contains(err.Error(), tc.field) ||
			strings.Contains(err.Error(), endpoint) || (tc.cfg.CAFile != "" && strings.Contains(err.Error(), tc.cfg.CAFile)) {
			t.Errorf("expected safe ErrConfig identifying %s, got %v", tc.field, err)
		}
	}
	longest := strings.Repeat("a", 61) + "_-9"
	if _, err := telemetry.Prepare(longest, telemetry.Config{}); err != nil {
		t.Fatalf("rejected 64-byte service name: %v", err)
	}
	for _, name := range []string{"", longest + "a", "Bad Service", "name\n"} {
		if _, err := telemetry.Start(t.Context(), name, telemetry.Config{}); !errors.Is(err, telemetry.ErrConfig) {
			t.Errorf("accepted invalid service name %q: %v", name, err)
		}
	}
	yamlFile := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(yamlFile, []byte("Telemetry:\n  Enabled: true\n  Endpoint: "+endpoint+"\n  CAFile: "+caFile+"\n  SampleRatio: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	type serviceConfig struct {
		Telemetry *telemetry.Config `yaml:"Telemetry"`
	}
	loaded, err := service.Load[serviceConfig](yamlFile)
	if err != nil || loaded.Telemetry == nil || !loaded.Telemetry.Enabled || loaded.Telemetry.ExportIntervalMillis != 0 {
		t.Fatalf("failed loading YAML telemetry config: %+v (%v)", loaded.Telemetry, err)
	}
}
