package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service/configerr"
)

type ownerConfig struct {
	LocalConfig `yaml:",inline"`
	Peers       struct {
		Rates Peer `yaml:"Rates"`
	} `yaml:"Peers"`
	Display struct {
		Prefix string `yaml:"Prefix"`
	} `yaml:"Display"`
}

func (c *ownerConfig) Validate() error { return c.Peers.Rates.Validate(c.LocalConfig) }

type slowConfig struct {
	Limit int `yaml:"Limit"`
}

func (slowConfig) Validate() error {
	time.Sleep(time.Second)
	return nil
}

func TestLoadConfigDeadlineDuringValidation(t *testing.T) {
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 7\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if got, err := LoadConfig[slowConfig](ctx, file, nil); !errors.Is(err, context.DeadlineExceeded) || got.Limit != 0 {
			t.Fatalf("expired load returned %+v, %v", got, err)
		}
		if got, err := LoadConfig[slowConfig](t.Context(), file, nil); err != nil || got.Limit != 7 {
			t.Fatalf("live load returned %+v, %v", got, err)
		}
	})
}

func TestServerConfig(t *testing.T) {
	const valid = `Profile: local
ListenOn: 127.0.0.1:8080
TimeoutMillis: 1000
MaxConcurrent: 32
MaxBytes: 512
Peers:
  Rates:
    Target: 127.0.0.1:8081
    TimeoutMillis: 500
Display:
  Prefix: public
`
	file := filepath.Join(t.TempDir(), "service.yaml")
	for _, tc := range []struct {
		name, input string
		accept      bool
	}{
		{"owner", valid, true},
		{"document end marker", valid + "...\n", true},
		{"extra", valid + "MaxBytez: 256\n", false},
		{"embedded name", valid + "LocalConfig: {}\n", false},
		{"unknown child", valid + "  Suffix: public\n", false},
		{"missing required", strings.Replace(valid, "MaxBytes: 512\n", "", 1), false},
		{"wrong case listenon", strings.Replace(valid, "ListenOn", "listenon", 1), false},
		{"wrong case maxbytes", strings.Replace(valid, "MaxBytes", "maxbytes", 1), false},
		{"wrong case peer", strings.Replace(valid, "Rates:", "rates:", 1), false},
		{"wrong case nested", strings.Replace(valid, "Prefix:", "prefix:", 1), false},
		{"missing", strings.Replace(valid, "MaxBytes", "MaxBytez", 1), false},
		{"duplicate", valid + "MaxBytes: 256\n", false},
		{"duplicate case", valid + "maxbytes: 256\n", false},
		{"nested duplicate", valid + "  Prefix: private\n", false},
		{"nested case", valid + "  prefix: private\n", false},
		{"ambiguous peer", strings.Replace(valid, "  Rates:", "  rates: {Target: 127.0.0.1:8083, TimeoutMillis: 400}\n  Rates:", 1), false},
		{"ambiguous target", strings.Replace(valid, "    Target:", "    target: 127.0.0.1:8083\n    Target:", 1), false},
		{"ambiguous timeout", strings.Replace(valid, "    TimeoutMillis:", "    timeoutmillis: 400\n    TimeoutMillis:", 1), false},
		{"merged duplicate", valid + "  <<: {Prefix: private}\n", false},
		{"merged wrong case", valid + "  <<: {prefix: private}\n", false},
		{"second", valid + "---\nMaxBytes: 256\n", false},
		{"trailing empty doc", valid + "---\n", false},
		{"self", strings.Replace(valid, "8081", "8080", 1), false},
		{"address", strings.Replace(valid, "127.0.0.1", "0.0.0.0", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load[ownerConfig](file)
			want := Peer{Target: "127.0.0.1:8081", TimeoutMillis: 500}
			if (err == nil) != tc.accept || err == nil && (c.MaxBytes != 512 || c.Display.Prefix != "public" || c.Peers.Rates != want) {
				t.Errorf("%s: config=%+v err=%v", tc.name, c, err)
			}
		})
	}
}

type limitConfig struct {
	Limit int `yaml:"Limit"`
}

var errPrivateValidator = errors.New("private-validator-value")

func (c limitConfig) Validate() error {
	if c.Limit < 0 {
		return errPrivateValidator
	}
	return nil
}

func TestLoadKeepsValidatorCausePrivate(t *testing.T) {
	file := filepath.Join(t.TempDir(), "private-config.yaml")
	if err := os.WriteFile(file, []byte("Limit: -1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load[limitConfig](file)
	if !errors.Is(err, configerr.ErrInvalid) || !errors.Is(err, errPrivateValidator) || cfg.Limit != 0 || strings.Contains(err.Error(), "private") {
		t.Fatalf("unexpected validation result: %+v, %v", cfg, err)
	}
}

func TestValidateConfig(t *testing.T) {
	if err := ValidateConfig[limitConfig](nil); !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("nil struct pointer: %v", err)
	}
	value := 1
	if err := ValidateConfig(&value); !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("non-struct pointer: %v", err)
	}
	plain := struct{ Name string }{Name: "ok"}
	if err := ValidateConfig(&plain); err != nil {
		t.Fatalf("plain struct: %v", err)
	}
	validValue := limitConfig{Limit: 1}
	if err := ValidateConfig(&validValue); err != nil {
		t.Fatalf("valid value validator: %v", err)
	}
	invalidValue := limitConfig{Limit: -1}
	if err := ValidateConfig(&invalidValue); !errors.Is(err, configerr.ErrInvalid) || !errors.Is(err, errPrivateValidator) || strings.Contains(err.Error(), "private") {
		t.Fatalf("invalid value validator: %v", err)
	}
	validPtr := ownerConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 32, MaxBytes: 512,
	}
	validPtr.Peers.Rates = Peer{Target: "127.0.0.1:8081", TimeoutMillis: 500}
	if err := ValidateConfig(&validPtr); err != nil {
		t.Fatalf("valid pointer validator: %v", err)
	}
	invalidPtr := validPtr
	invalidPtr.Peers.Rates.Target = "127.0.0.1:8080"
	if err := ValidateConfig(&invalidPtr); !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("invalid pointer validator: %v", err)
	}
}

func TestLoadKeepsYAMLCausePrivate(t *testing.T) {
	file := filepath.Join(t.TempDir(), "private-config.yaml")
	for _, input := range []string{"Limit: [private", "Limit: 1\nprivate: 2"} {
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load[limitConfig](file)
		cause, ok := errors.AsType[*yaml.LoadError](err)
		if !ok || cause.Mark.Line == 0 || !errors.Is(err, configerr.ErrInvalid) || cfg.Limit != 0 {
			t.Errorf("missing YAML location or partial load: %+v, %v", cfg, err)
		}
		if strings.Contains(fmt.Sprintf("%+v %#v", err, err), "private") {
			t.Error("configuration diagnostic exposed YAML input")
		}
	}
}

func TestLoadReportsYAMLFailureWithoutInput(t *testing.T) {
	file := filepath.Join(t.TempDir(), "private-config.yaml")
	for _, tc := range []struct{ input, want string }{
		{"Limit: [private", "invalid_document"},
		{"Limit: 1\n---\nLimit: [private", "invalid_document"},
		{"# private", "invalid_document"},
		{"Limit: 1\n---\nprivate: 2", "invalid_document"},
		{"{}", "expected_nonempty_mapping"},
		{"private: 1\nprivate: 2", "duplicate_key line=2"},
		{"&key private: 1\n*key: 2", "duplicate_key line=2"},
		{"Keys: [ {1: private} ]", "non_string_key line=1"},
		{"<<: {Limit: private}", "merge_key line=1"},
		{"Limit: private", "schema"},
	} {
		if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
			t.Fatal(err)
		}
		want := "configuration_invalid component=config reason=" + tc.want
		if _, err := Load[limitConfig](file); !errors.Is(err, configerr.ErrInvalid) || err.Error() != want {
			t.Errorf("Load(%q) = %v, want %q", tc.input, err, want)
		}
	}
}

func TestLoadNestedSettings(t *testing.T) {
	type target struct {
		Address string `yaml:"Host"`
	}
	type settings struct {
		Group struct {
			Targets []target `yaml:"Targets"`
		} `yaml:"Group"`
	}
	file := filepath.Join(t.TempDir(), "service.yml")
	for _, tc := range []struct {
		entry string
		valid bool
	}{
		{"Host: example.org", true},
		{"host: example.org", false},
		{"Host: example.org, Host: other.org", false},
		{"Host: example.org, HOST: other.org", false},
		{"Host: example.org, Address: other.org", false},
		{"Host: example.org, wrong: 0", false},
	} {
		data := "Group:\n  Targets:\n    - {" + tc.entry + "}\n"
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := Load[settings](file)
		if (err == nil) != tc.valid || err == nil && (len(c.Group.Targets) != 1 || c.Group.Targets[0].Address != "example.org") {
			t.Errorf("%s: config=%+v err=%v", tc.entry, c, err)
		}
	}
}

func TestLoadRejectsOversizeConfigWithoutPublishing(t *testing.T) {
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 10\n#"+strings.Repeat("x", 1<<20)), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load[limitConfig](file)
	if err == nil || strings.Contains(err.Error(), file) || cfg.Limit != 0 {
		t.Fatalf("oversized YAML returned %v, limit=%d", err, cfg.Limit)
	}
}

func TestLoadRequiresRegularNonEmptyYAMLMapping(t *testing.T) {
	for _, ext := range []string{".yaml", ".yml"} {
		file := filepath.Join(t.TempDir(), "service"+ext)
		if err := os.WriteFile(file, []byte("Limit: 10\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if c, err := Load[limitConfig](file); err != nil || c.Limit != 10 {
			t.Fatalf("Load(%s) = (%+v, %v), want Limit=10", ext, c, err)
		}
	}
	for _, input := range []string{"", "# comment only\n", "null\n", "~\n", "---\n", "{}\n", "123\n", "\"scalar\"\n", "- item\n"} {
		file := filepath.Join(t.TempDir(), "service.yaml")
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load[limitConfig](file); err == nil {
			t.Errorf("accepted non-mapping or empty document %q", input)
		}
	}
	for _, ext := range []string{".json", ".json5", ".toml", ""} {
		file := filepath.Join(t.TempDir(), "service"+ext)
		data := `{"Limit": 10}`
		if ext == ".toml" {
			data = "Limit = 10"
		}
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load[limitConfig](file); err == nil {
			t.Errorf("accepted %q input", ext)
		}
	}
	dir := filepath.Join(t.TempDir(), "dir.yaml")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := Load[limitConfig](dir); err == nil {
		t.Error("accepted directory named dir.yaml")
	}
	if _, err := Load[limitConfig](filepath.Join(t.TempDir(), "missing.yaml")); !errors.Is(err, regfile.ErrRead) || !errors.Is(err, configerr.ErrInvalid) {
		t.Errorf("missing file must preserve the read cause and configuration category: %v", err)
	} else if detail, ok := configerr.Diagnostic(err); !ok || detail != "configuration_invalid component=config reason=unreadable" {
		t.Errorf("missing file diagnostic = %q, want a fieldless unreadable error", detail)
	}
}

func TestLoadProtectedServer(t *testing.T) {
	const valid = `ListenOn: 0.0.0.0:8443
TimeoutMillis: 5000
ShutdownWaitMillis: 7000
MaxConcurrent: 32
MaxBytes: 4096
`
	file := filepath.Join(t.TempDir(), "server.yaml")
	for _, input := range []string{
		valid + "Profile: local\n",
		strings.Replace(valid, "ShutdownWaitMillis: 7000\n", "", 1),
		strings.Replace(valid, "7000", "6999", 1),
		strings.Replace(valid, "5000", "9223372036854775807", 1),
		strings.Replace(valid, "7000", "9223372036854775808", 1),
		valid,
	} {
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load[Server](file); (err == nil) != (input == valid) {
			t.Errorf("config %q: %v", input, err)
		}
	}
}

func TestConfigValidateBounds(t *testing.T) {
	minimum := LocalConfig{Profile: "local", ListenOn: "127.0.0.1:1", TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1}
	maximum := LocalConfig{Profile: "local", ListenOn: "127.0.0.1:65535", TimeoutMillis: 2000, MaxBytes: 1 << 20, MaxConcurrent: 1024}
	for _, c := range []LocalConfig{minimum, maximum} {
		if err := c.Validate(); err != nil {
			t.Errorf("rejected valid boundary %+v: %v", c, err)
		}
	}
	for name, invalidate := range map[string]func(*LocalConfig){
		"profile":          func(c *LocalConfig) { c.Profile = "production" },
		"short timeout":    func(c *LocalConfig) { c.TimeoutMillis = 99 },
		"long timeout":     func(c *LocalConfig) { c.TimeoutMillis = 2001 },
		"small body limit": func(c *LocalConfig) { c.MaxBytes = 255 },
		"large body limit": func(c *LocalConfig) { c.MaxBytes = 1<<20 + 1 },
		"no concurrency":   func(c *LocalConfig) { c.MaxConcurrent = 0 },
		"high concurrency": func(c *LocalConfig) { c.MaxConcurrent = 1025 },
	} {
		c := minimum
		invalidate(&c)
		if c.Validate() == nil {
			t.Errorf("accepted %s: %+v", name, c)
		}
	}
}

func TestLocalTimeoutCeilingPrecedesListenerValidation(t *testing.T) {
	peer := Peer{Target: "127.0.0.1:8081", TimeoutMillis: 1950}
	server := LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 256, MaxConcurrent: 1}
	caller := Caller{ListenOn: server.ListenOn, TimeoutMillis: 2000, MaxBytes: 256}
	if err := server.Validate(); err != nil {
		t.Fatalf("local server rejected ceiling: %v", err)
	}
	if err := peer.ValidateLocalCaller(caller); err != nil {
		t.Fatalf("local peer rejected ceiling: %v", err)
	}

	server.ListenOn, server.TimeoutMillis = "invalid", 2001
	caller.ListenOn, caller.TimeoutMillis = "invalid", 2001
	const want = "configuration_invalid component=server field=TimeoutMillis reason=out_of_range"
	if err := server.Validate(); !errors.Is(err, configerr.ErrInvalid) || err.Error() != want {
		t.Errorf("local server validation = %v, want %q", err, want)
	}
	if err := peer.ValidateLocalCaller(caller); !errors.Is(err, configerr.ErrInvalid) || err.Error() != want {
		t.Errorf("local peer validation = %v, want %q", err, want)
	}
}

func TestLocalEndpointsRequireCanonicalLoopback(t *testing.T) {
	c := LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1}
	for _, address := range []string{
		"", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:08081",
		"localhost:8081", "0.0.0.0:8081", "127.0.0.2:8081", "[::1]:8081",
		"[::ffff:127.0.0.1]:8081", "dns:///127.0.0.1:8081",
	} {
		listener := c
		listener.ListenOn = address
		if listener.Validate() == nil {
			t.Errorf("accepted listener %q", address)
		}
		peer := Peer{Target: address, TimeoutMillis: 25}
		if peer.Validate(c) == nil {
			t.Errorf("accepted peer %q", address)
		}
	}
}

func TestPeerValidate(t *testing.T) {
	c := LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1}
	peer := Peer{Target: "127.0.0.1:8081", TimeoutMillis: 25}
	for _, tc := range []struct {
		caller  int64
		timeout int64
		valid   bool
	}{
		{100, 24, false},
		{100, 25, true},
		{100, 50, true},
		{100, 51, false},
		{2000, 1950, true},
		{2000, 1951, false},
	} {
		caller := c
		caller.TimeoutMillis = tc.caller
		p := peer
		p.TimeoutMillis = tc.timeout
		if err := p.Validate(caller); (err == nil) != tc.valid {
			t.Errorf("caller %dms, peer %dms: expected valid=%t, got %v", tc.caller, tc.timeout, tc.valid, err)
		}
	}
	self := Peer{Target: c.ListenOn, TimeoutMillis: 25}
	if self.Validate(c) == nil {
		t.Error("accepted caller as its own peer")
	}
	c.Profile = "production"
	if peer.Validate(c) == nil {
		t.Error("accepted peer for an invalid caller")
	}
}

func TestLoadRejectsInvalidTargets(t *testing.T) {
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 10\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if valid, err := Load[limitConfig](file); err != nil || valid.Limit != 10 {
		t.Fatalf("Load valid target = (%+v, %v), want Limit=10", valid, err)
	}
	if c, err := Load[*limitConfig](file); err == nil || c != nil {
		t.Errorf("Load accepted a pointer: %v, %v", c, err)
	}
	if c, err := Load[map[string]int](file); err == nil || c != nil {
		t.Errorf("Load accepted a map: %v, %v", c, err)
	}
}

func TestLoadStrictnessPointersMapsAndSideEffectFree(t *testing.T) {
	type optionalBlock struct {
		Enabled bool  `yaml:"Enabled"`
		Limit   int64 `yaml:"Limit"`
	}
	type optionalConfig struct {
		LocalConfig `yaml:",inline"`
		Optional    *optionalBlock    `yaml:"Optional"`
		Labels      map[string]string `yaml:"Labels"`
		Ignored     string            `yaml:"-"`
	}
	const valid = `Profile: local
ListenOn: 127.0.0.1:8080
TimeoutMillis: 1000
MaxConcurrent: 32
MaxBytes: 512
`
	file := filepath.Join(t.TempDir(), "optional.yaml")
	for _, tc := range []struct {
		name      string
		input     string
		accept    bool
		wantOpt   bool
		wantLimit int64
	}{
		{"omitted pointer", valid, true, false, 0},
		{"null pointer", valid + "Optional: null\n", true, false, 0},
		{"present pointer", valid + "Optional:\n  Enabled: true\n  Limit: 42\n", true, true, 42},
		{"map keys", valid + "Labels:\n  Env: dev\n", true, false, 0},
		{"map key alias", valid + "Labels:\n  Name: &key Env\n  *key: dev\n", true, false, 0},
		{"lowercase field", strings.Replace(valid, "MaxBytes", "maxbytes", 1), false, false, 0},
		{"unknown field", valid + "Extra: 1\n", false, false, 0},
		{"embedded struct name", valid + "LocalConfig: {}\n", false, false, 0},
		{"ignored yaml tag", valid + "Ignored: secret\n", false, false, 0},
		{"delimiter mismatch", strings.Replace(valid, "MaxBytes", "max_bytes", 1), false, false, 0},
		{"unicode long-s mismatch", strings.Replace(valid, "MaxBytes", "MaxByte\u017f", 1), false, false, 0},
		{"unicode kelvin mismatch", strings.Replace(valid, "TimeoutMillis", "TimeoutMilli\u212a", 1), false, false, 0},
		{"duplicate field", valid + "MaxBytes: 256\n", false, false, 0},
		{"second document", valid + "---\nProfile: local\n", false, false, 0},
		{"nested struct duplicate", valid + "Optional:\n  Enabled: true\n  Limit: 1\n  Limit: 2\n", false, false, 0},
		{"map duplicate", valid + "Labels:\n  Env: prod\n  Env: dev\n", false, false, 0},
		{"map alias duplicate", valid + "Labels:\n  &k Env: prod\n  *k: dev\n", false, false, 0},
		{"non-string top key", valid + "1: bad\n", false, false, 0},
		{"non-string map key", valid + "Labels:\n  1: bad\n", false, false, 0},
		{"merged duplicate", valid + "<<: {MaxBytes: 256}\n", false, false, 0},
		{"quoted merge key", valid + "\"<<\": {MaxBytes: 256}\n", false, false, 0},
		{"int64 overflow", valid + "Optional:\n  Enabled: true\n  Limit: 9223372036854775808\n", false, false, 0},
		{"validate failure", strings.Replace(valid, "Profile: local", "Profile: production", 1), false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load[optionalConfig](file)
			if (err == nil) != tc.accept {
				t.Fatalf("Load = %v, want accept=%t (config=%+v)", err, tc.accept, c)
			}
			if !tc.accept {
				if !reflect.DeepEqual(c, optionalConfig{}) {
					t.Fatalf("failed Load returned partial configuration: %+v", c)
				}
				return
			}
			if (c.Optional != nil) != tc.wantOpt {
				t.Fatalf("Optional = %+v, want present=%t", c.Optional, tc.wantOpt)
			}
			if tc.wantOpt && (!c.Optional.Enabled || c.Optional.Limit != tc.wantLimit) {
				t.Fatalf("Optional = %+v, want Enabled=true Limit=%d", c.Optional, tc.wantLimit)
			}
		})
	}
}

func TestParseConfigFlag(t *testing.T) {
	const (
		invalid  = "configuration_invalid component=config reason=invalid_flags"
		conflict = "configuration_invalid component=config field=-f reason=conflict"
		required = "configuration_invalid component=config field=-f reason=required"
	)
	for _, tc := range []struct {
		name        string
		defaultFile string
		args        []string
		want        string
		diagnostic  string
	}{
		{"uses_default", "etc/app.yaml", nil, "etc/app.yaml", ""},
		{"explicit_flag", "etc/app.yaml", []string{"-f", "custom.yaml"}, "custom.yaml", ""},
		{"explicit_equals_no_default", "", []string{"-f=custom.yaml"}, "custom.yaml", ""},
		{"missing_when_no_default", "", nil, "", required},
		{"blank_default", "   ", nil, "", required},
		{"blank_flag_value", "etc/app.yaml", []string{"-f", ""}, "", required},
		{"whitespace_flag_value", "etc/app.yaml", []string{"-f", " \t "}, "", required},
		{"duplicate_flag", "etc/app.yaml", []string{"-f", "a.yaml", "-f", "b.yaml"}, "", conflict},
		{"duplicate_precedes_blank_path", "etc/app.yaml", []string{"-f", "a.yaml", "-f="}, "", conflict},
		{"syntax_precedes_duplicate", "etc/app.yaml", []string{"-f", "a.yaml", "-f=", "-private"}, "", invalid},
		{"extra_positional_arg", "etc/app.yaml", []string{"-f", "a.yaml", "extra"}, "", invalid},
		{"positional_only", "etc/app.yaml", []string{"extra"}, "", invalid},
		{"unknown_flag", "etc/app.yaml", []string{"-x", "1"}, "", invalid},
		{"help_flag", "etc/app.yaml", []string{"-h"}, "", invalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseConfigFlag(tc.defaultFile, tc.args)
			if got != tc.want || (err == nil) != (tc.diagnostic == "") {
				t.Fatalf("ParseConfigFlag(%q, %q) = (%q, %v), want (%q, %q)", tc.defaultFile, tc.args, got, err, tc.want, tc.diagnostic)
			}
			if err != nil && (!errors.Is(err, configerr.ErrInvalid) || err.Error() != tc.diagnostic) {
				t.Errorf("ParseConfigFlag error = %v, want %q", err, tc.diagnostic)
			}
		})
	}
}

func TestLocalStartupReason(t *testing.T) {
	listenErr := errors.New("private listener cause")
	configErr := configerr.New("server").Field("ListenOn", configerr.Invalid)
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"listener_precedes_config", errors.Join(configErr, listenErr), "listen_failed"},
		{"canceled", context.Canceled, "startup_canceled"},
		{"expired", context.DeadlineExceeded, "startup_timeout"},
		{"config", errors.Join(errors.New("private cleanup"), configErr), "configuration_invalid component=server field=ListenOn reason=invalid"},
		{"assembly", errors.Join(configErr, configerr.ErrAssembly), "assembly_invalid"},
		{"fallback", errors.New("private startup cause"), "startup or shutdown failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := LocalStartupReason(tc.err, listenErr); got != tc.want {
				t.Errorf("LocalStartupReason = %q, want %q", got, tc.want)
			}
		})
	}
}
