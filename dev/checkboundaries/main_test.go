package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testModulePrefix = "example.com/product/"

func TestIndependentCapabilities(t *testing.T) {
	const platform = testModulePrefix + "internal/platform/"
	for _, tc := range []struct {
		from, dep string
		allowed   bool
	}{
		{"internal/platform/web", platform + "proc", false},
		{"internal/platform/web", platform + "internal/drain", true},
		{"internal/platform/web/httpapi", platform + "proc", true},
		{"internal/platform/web/httpclient", platform + "proc", false},
		{"internal/platform/rpc/peer", platform + "internal/drain", true},
		{"internal/platform/internal/drain", platform + "proc", false},
		{"internal/platform/service", platform + "internal/runtimemetrics", true},
		{"internal/platform/web/httpclient", platform + "internal/httpscheck", true},
		{"internal/platform/postgres", platform + "internal/tablecheck", true},
		{"internal/platform/internal/tablecheck", platform + "web/pgapi", false},
		{"internal/platform/internal/httpscheck", platform + "proc", false},
		{"internal/platform/internal/runtimemetrics", platform + "worker", false},
		{"internal/platform/idempotency/httpcommand", "github.com/jackc/pgx/v5", false},
		{"internal/platform/idempotency/pghttp", "github.com/jackc/pgx/v5", true},
		{"internal/platform/rpc/peer/rpcclient", platform + "web/pgapi", false},
		{"internal/platform/rpc/delegation", platform + "proc", false},
		{"internal/platform/identity", platform + "web", false},
		{"internal/platform/identity", platform + "web/httpapi", false},
		{"internal/platform/identity", platform + "web/httpclient", true},
		{"internal/platform/identity", "net/http", true},
		{"internal/platform/identity/bearer", platform + "web", true},
		{"internal/platform/internal/trustassembly", platform + "identity/bearer", false},
		{"internal/platform/rpc/delegation", "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp", false},
		{"internal/platform/rpc/delegatedrpc", platform + "web", false},
		{"internal/platform/rpc/delegation/portal", platform + "proc", true},
		{"internal/platform/mail/mailenqueue", platform + "jobs", false},
		{"internal/platform/payments/stripe/stripeclient", platform + "payments/payworker", false},
		{"internal/platform/webhook/resendhook", platform + "webhook/ingest", false},
		{"internal/platform/postgres", platform + "worker", false},
		{"internal/platform/jobs/enqueue", platform + "jobs", false},
		{"internal/platform/jobs/enqueue", platform + "jobs/producer", false},
		{"internal/platform/jobs/enqueue", platform + "jobs/privileges", true},
		{"internal/platform/jobs/privileges", platform + "jobs", false},
		{"internal/platform/jobs/privileges", platform + "postgres/migrate", false},
		{"internal/platform/jobs/producer", platform + "jobs/enqueue", true},
		{"internal/platform/jobs", platform + "jobs/enqueue", true},
		{"internal/platform/jobs", platform + "worker", true},
		{"internal/platform/web/pgapi", platform + "proc", true},
		{"internal/platform/cache/sharedread", platform + "proc", true},
		{"internal/platform/cache/sharedread", "github.com/redis/go-redis/v9", false},
		{"internal/platform/cache/sharedread", "github.com/jackc/pgx/v5/pgxpool", false},
		{"internal/platform/cache/valkeyview", "github.com/redis/go-redis/v9", true},
		{"internal/platform/messaging/outbox", platform + "proc", false},
		{"internal/platform/messaging/outbox/outboxjob", platform + "proc", true},
		{"internal/platform/messaging/outbox/relay", platform + "worker", true},
		{"examples/http/cmd/api", "google.golang.org/grpc", false},
		{"examples/http/cmd/api", "go.opentelemetry.io/otel/sdk/trace", true},
		{"examples/http/cmd/api", "go.opentelemetry.io/otel/exporters/otlp/otlptrace", false},
		{"examples/audit/cmd/subscriber", "github.com/riverqueue/river", false},
	} {
		err := checkPackage(testModulePrefix, listedPackage{ImportPath: testModulePrefix + tc.from, Deps: []string{tc.dep}})
		if (err == nil) != tc.allowed {
			t.Errorf("%s depending on %s: got %v, want allowed=%t", tc.from, tc.dep, err, tc.allowed)
		}
	}
}

func TestPlatformPackageMatchesDirectory(t *testing.T) {
	okErr := checkPackage(testModulePrefix, listedPackage{
		ImportPath: testModulePrefix + "internal/platform/web/managedhttp",
		Name:       "managedhttp",
	})
	if okErr != nil {
		t.Fatalf("matching platform package name: %v", okErr)
	}
	err := checkPackage(testModulePrefix, listedPackage{
		ImportPath: testModulePrefix + "internal/platform/web/managed",
		Name:       "managedhttp",
	})
	const want = "declares package managedhttp: platform package name must match directory managed"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("mismatched platform package name = %v, want %q", err, want)
	}
}

func TestRunUsesDeclaredModule(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("GOWORK", "off")
	t.Setenv("CGO_ENABLED", "1")
	t.Setenv("GOFLAGS", "-race")
	write := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.com/product\n\ngo 1.27.5\n")
	write("internal/platform/web/web.go", "package web\n")
	write("examples/notes/integration/probe.go", "package integration\n")
	write("examples/notes/notes.go", "package notes\n")
	if err := run(t.Context()); err != nil {
		t.Fatalf("check renamed module without prohibited import: %v", err)
	}

	write("examples/notes/notes.go", "package notes\nimport _ \"example.com/product/examples/notes/integration\"\n")
	err := run(t.Context())
	const want = "example.com/product/examples/notes imports example.com/product/examples/notes/integration: example packages outside integration cannot import integration packages"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("check renamed module = %v, want %q", err, want)
	}

	write("go.mod", "go 1.27.5\n")
	err = run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "go.mod: missing module declaration") {
		t.Fatalf("check without module directive = %v, want missing module declaration", err)
	}
}

func TestRunChecksTestsSubmodule(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("GOWORK", "off")
	t.Setenv("CGO_ENABLED", "1")
	t.Setenv("GOFLAGS", "-race")
	write := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const rootMod = "module example.com/product\n\ngo 1.27.5\n"
	const testsMod = "module example.com/product/tests\n\ngo 1.27.5\n\nrequire example.com/product v0.0.0\n\nreplace example.com/product => ..\n"
	write("go.mod", rootMod)
	write("internal/platform/web/web.go", "package web\n")
	write("tests/go.mod", testsMod)
	write("tests/integration/notes/notes.go", "package notes\nimport _ \"example.com/product/internal/platform/web\"\n")
	write("tests/integration/invitations/invitations.go", "package invitations\n")
	if err := run(t.Context()); err != nil {
		t.Fatalf("valid dual-module layout rejected: %v", err)
	}

	write("tests/integration/notes/notes.go", "package notes\nimport _ \"example.com/product/tests/integration/invitations\"\n")
	err := run(t.Context())
	const wantCross = "example.com/product/tests/integration/notes imports example.com/product/tests/integration/invitations: example packages cannot import another example's implementation"
	if err == nil || !strings.Contains(err.Error(), wantCross) {
		t.Fatalf("cross-example import in tests submodule = %v, want %q", err, wantCross)
	}

	write("tests/integration/notes/notes.go", "package notes\n")
	write("tests/go.mod", testsMod+"\nrequire github.com/json-iterator/go v1.1.12 // indirect\n")
	err = run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "tests/go.mod: forbidden module github.com/json-iterator/go") {
		t.Fatalf("banned module in tests/go.mod = %v", err)
	}

	write("tests/go.mod", "module example.com/other/tests\n\ngo 1.27.5\n")
	err = run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "tests/go.mod: module path") {
		t.Fatalf("mismatched tests/go.mod module path = %v", err)
	}
}

func TestCheckGoMod(t *testing.T) {
	valid := `module example.com/backend

go 1.27.5

require (
	github.com/google/uuid2 v1.0.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/pkg/errors-extra v1.0.0
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
)
`
	prefix, err := checkGoMod(t.Context(), "go.mod", []byte(valid))
	if err != nil {
		t.Fatalf("valid go.mod rejected: %v", err)
	}
	if prefix != "example.com/backend/" {
		t.Fatalf("checkGoMod() prefix = %q, want example.com/backend/", prefix)
	}

	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "banned_indirect_module",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/json-iterator/go v1.1.12 // indirect\n",
			want: "forbidden module github.com/json-iterator/go",
		},
		{
			name: "banned_subpath_module",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/gogo/protobuf/proto v1.3.2 // indirect\n",
			want: "forbidden module github.com/gogo/protobuf/proto",
		},
		{
			name: "banned_direct_google_uuid",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/google/uuid v1.6.0\n",
			want: "forbidden direct module github.com/google/uuid",
		},
		{
			name: "banned_direct_prometheus",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/prometheus/client_golang v1.25.0\n",
			want: "forbidden direct module github.com/prometheus/client_golang",
		},
		{
			name: "banned_go_zero",
			body: "module example.com/backend\n\ngo 1.27.5\n\nrequire github.com/zeromicro/go-zero v1.11.0\n",
			want: "forbidden module github.com/zeromicro/go-zero",
		},
		{
			name: "invalid_syntax",
			body: "not valid go.mod",
			want: "go.mod:",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := checkGoMod(t.Context(), "go.mod", []byte(tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("checkGoMod() = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestTelemetryDependencies(t *testing.T) {
	const root = "internal/platform/telemetry"
	const sdk = "go.opentelemetry.io/otel/sdk"
	const exporter = "go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	for _, tc := range []struct {
		from, dep string
		allowed   bool
	}{
		{root, exporter, true},
		{root + "/oteltest", sdk + "/metric", true},
		{root + "/oteltest", testModulePrefix + root, false},
		{root + "/otelviews", exporter, false},
		{root + "/otelmetric", "go.opentelemetry.io/otel/metric", true},
		{root + "/otelmetric", sdk + "/metric", false},
		{root + "/correlation", sdk + "/trace", false},
		{"internal/platform/service", sdk + "/metric", false},
		{"internal/platform/web", sdk + "/trace", true},
		{"internal/platform/web", sdk + "/metric", false},
		{"internal/platform/rpc/peer", sdk + "/metric", false},
	} {
		err := checkRuntimeDeps(testModulePrefix, testModulePrefix+tc.from, tc.from, []string{tc.dep})
		if (err == nil) != tc.allowed {
			t.Errorf("%s depending on %s: got %v, want allowed=%t", tc.from, tc.dep, err, tc.allowed)
		}
	}
}

func TestCheckPackageEnforcesPlatformTestHelperBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pkg     listedPackage
		wantErr string
	}{
		{
			name: "platform_test_may_import_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/web_test [" + testModulePrefix + "internal/platform/web.test]",
				ForTest:    testModulePrefix + "internal/platform/web",
				Imports:    []string{testModulePrefix + "internal/platform/telemetry/oteltest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "example_test_may_import_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/notes/internal/svc [" + testModulePrefix + "examples/notes/internal/svc.test]",
				ForTest:    testModulePrefix + "examples/notes/internal/svc",
				Imports:    []string{testModulePrefix + "internal/platform/postgres/postgrestest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "platform_helper_may_link_testing",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/rpc/peer/peertest",
				Imports:    []string{testModulePrefix + "internal/platform/telemetry/oteltest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "tests_fixture_may_link_testing",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "tests/fixtures/probe",
				Imports:    []string{testModulePrefix + "internal/platform/telemetry/oteltest"},
				Deps:       []string{"testing"},
			},
		},
		{
			name: "platform_prod_cannot_link_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/web",
				Deps:       []string{testModulePrefix + "internal/platform/telemetry/oteltest"},
			},
			wantErr: "oteltest",
		},
		{
			name: "example_prod_cannot_link_helper",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/notes/internal/svc",
				Deps:       []string{testModulePrefix + "internal/platform/postgres/postgrestest"},
			},
			wantErr: "postgrestest",
		},
		{
			name: "prod_cannot_link_testing",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/web",
				Deps:       []string{"testing"},
			},
			wantErr: "links testing",
		},
		{
			name: "example_cannot_cross_import_other_example",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "examples/notes/internal/svc",
				Imports:    []string{testModulePrefix + "tests/integration/invitations"},
			},
			wantErr: "tests/integration/invitations",
		},
		{
			name: "example_may_import_shared_proto_gen",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "tests/integration/inventory/events/subscriber",
				Imports:    []string{testModulePrefix + "tests/integration/payments/events/gen/events/payments/v1"},
			},
		},
		{
			name: "platform_helper_cannot_link_banned_module",
			pkg: listedPackage{
				ImportPath: testModulePrefix + "internal/platform/rpc/peer/peertest",
				Deps:       []string{"testing", "github.com/gogo/protobuf/proto"},
			},
			wantErr: "gogo/protobuf",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkPackage(testModulePrefix, tc.pkg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkPackage() = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestCheckCommandAndServingDepsPrefixBoundaries(t *testing.T) {
	const serving = "examples/http/cmd/api"
	const worker = "tests/integration/payments/cmd/worker"

	for _, tc := range []struct {
		name    string
		from    string
		dep     string
		wantErr string
	}{
		{"worker_exact_goose_rejected", worker, "github.com/pressly/goose", "only migration commands may link Goose"},
		{"worker_subpath_goose_rejected", worker, "github.com/pressly/goose/v3", "only migration commands may link Goose"},
		{"worker_goose_prefix_non_collision_allowed", worker, "github.com/pressly/goose-extra", ""},
		{"prune_goose_rejected", "tests/integration/payments/cmd/prune", "github.com/pressly/goose/v3", "only migration commands may link Goose"},
		{"prune_jobs_allowed", "tests/integration/payments/cmd/prune", testModulePrefix + "internal/platform/jobs", ""},
		{"serving_subpath_goose_rejected", serving, "github.com/pressly/goose/v3", "only migration commands may link Goose"},
		{"serving_exact_nats_rejected", serving, "github.com/nats-io/nats.go", "serving commands cannot link background dependencies"},
		{"serving_subpath_nats_rejected", serving, "github.com/nats-io/nats.go/jetstream", "serving commands cannot link background dependencies"},
		{"serving_nats_prefix_non_collision_allowed", serving, "github.com/nats-io/nats.go2", ""},
		{"serving_payments_worker_prefix_non_collision_allowed", serving, testModulePrefix + "tests/integration/payments/worker_extra", ""},
		{"serving_exact_payments_worker_rejected", serving, testModulePrefix + "tests/integration/payments/worker", "serving commands cannot link background dependencies"},
		{"ticket_server_rejects_background_dependencies", "tests/integration/tickets/cmd/api", testModulePrefix + "tests/integration/tickets/worker", "serving commands cannot link background dependencies"},
		{"serving_exact_resendworker_rejected", serving, testModulePrefix + "internal/platform/mail/resendworker", "serving commands cannot link background dependencies"},
		{"serving_exact_smtpworker_rejected", serving, testModulePrefix + "internal/platform/mail/smtpworker", "serving commands cannot link background dependencies"},
		{"protected_notes_excludes_display_store", "tests/integration/notes/cmd/notes", "github.com/redis/go-redis/v9", "protected notes cannot use public display storage"},
		{"immutable_notes_can_cache", "tests/integration/notes/cmd/display", "github.com/redis/go-redis/v9", ""},
		{"nilshift_unclassified_command_rejected", "examples/http/cmd/mystery", testModulePrefix + "internal/platform/web", "unclassified command"},
		{"product_custom_serving_command_allowed", "services/approvals/cmd/approvals", testModulePrefix + "internal/platform/web", ""},
		{"product_custom_serving_command_rejects_nats", "services/approvals/cmd/approvals", "github.com/nats-io/nats.go", "serving commands cannot link background dependencies"},
		{"product_custom_serving_command_rejects_smtpworker", "services/approvals/cmd/approvals", testModulePrefix + "internal/platform/mail/smtpworker", "serving commands cannot link background dependencies"},
		{"product_custom_serving_command_rejects_goose", "services/approvals/cmd/approvals", "github.com/pressly/goose/v3", "only migration commands may link Goose"},
		{"product_root_serving_command_allowed", "cmd/approvals", testModulePrefix + "internal/platform/web", ""},
		{"product_root_serving_command_rejects_nats", "cmd/approvals", "github.com/nats-io/nats.go", "serving commands cannot link background dependencies"},
		{"product_root_serving_command_rejects_goose", "cmd/approvals", "github.com/pressly/goose/v3", "only migration commands may link Goose"},
		{"product_root_worker_allows_nats", "cmd/worker", "github.com/nats-io/nats.go", ""},
		{"product_root_worker_rejects_goose", "cmd/worker", "github.com/pressly/goose/v3", "only migration commands may link Goose"},
		{"product_root_migrate_allows_goose", "cmd/migrate", "github.com/pressly/goose/v3", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkCommandDeps(testModulePrefix, testModulePrefix+tc.from, tc.from, []string{tc.dep})
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkCommandDeps(%q, [%q]) = %v, want nil", tc.from, tc.dep, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkCommandDeps(%q, [%q]) = %v, want substring %q", tc.from, tc.dep, err, tc.wantErr)
			}
		})
	}
}

func TestCheckTestFileBuildTags(t *testing.T) {
	for _, tc := range []struct {
		name    string
		src     string
		wantErr string
	}{
		{"allowed_tag", "//go:build integration && unix\n\npackage sample\n", ""},
		{"no_tags", "package sample\n", ""},
		{"plus_build_rejected", "// +build integration\n\npackage sample\n", "sample_test.go:1: use //go:build"},
		{"unregistered_tag_rejected", "\n//go:build customtag\n\npackage sample\n", "sample_test.go:2: unregistered test build tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTestFileBuildTags("sample_test.go", []byte(tc.src))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkTestFileBuildTags() = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestCheckGoComments(t *testing.T) {
	for _, tc := range []struct {
		name string
		file string
		src  string
	}{
		{
			name: "directives_only",
			file: "sample.go",
			src:  "//go:build integration\n\npackage sample\n\n//go:embed schema.sql\nvar schema string\n\nfunc f() {\n\t_ = 1 //nolint:forbidigo // allowed explanation\n}\n",
		},
		{
			name: "generated_file_allows_comments",
			file: "sample.go",
			src:  "// Code generated by protoc-gen-go. DO NOT EDIT.\n\npackage sample\n\n// generated doc comment\nfunc f() {}\n",
		},
		{
			name: "exported_godoc_allowed_in_source",
			file: "sample.go",
			src:  "// Package sample documents exported symbols.\npackage sample\n\n// ErrFailed reports a failure.\nvar ErrFailed error\n\n// Config configures sample.\ntype Config struct {\n\t// Limit caps work.\n\tLimit int\n}\n\n// Run executes work.\nfunc (Config) Run() {}\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkGoComments(tc.file, []byte(tc.src)); err != nil {
				t.Fatalf("valid Go file rejected: %v", err)
			}
		})
	}

	for _, tc := range []struct {
		name string
		file string
		src  string
	}{
		{
			name: "unexported_func_comment",
			file: "sample.go",
			src:  "package sample\n\n// explanatory comment\nfunc f() {}\n",
		},
		{
			name: "body_comment_in_exported_func",
			file: "sample.go",
			src:  "package sample\n\nfunc Ok() {\n\t// inline comment\n\t_ = 1\n}\n",
		},
		{
			name: "exported_doc_in_test_file_rejected",
			file: "sample_test.go",
			src:  "package sample\n\n// Doc comment not allowed in tests.\nfunc TestOk() {}\n",
		},
		{
			name: "block_comment_on_exported_func",
			file: "sample.go",
			src:  "package sample\n\n/* block */\nfunc Ok() {}\n",
		},
		{
			name: "space_before_nolint",
			file: "sample.go",
			src:  "package sample\n\nfunc f() {\n\t_ = 1 // nolint:forbidigo\n}\n",
		},
		{
			name: "generated_comment_after_package",
			file: "sample.go",
			src:  "package sample\n\n// Code generated by fake. DO NOT EDIT.\nfunc Ok() {}\n",
		},
		{
			name: "unchecked_directive",
			file: "sample.go",
			src:  "package sample\n\n//line fake.go:1\nfunc Ok() {}\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkGoComments(tc.file, []byte(tc.src)); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestCheckGoTree(t *testing.T) {
	dir := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("pkg/clean.go", "// Package pkg provides clean helpers.\npackage pkg\n\n// Ok succeeds.\nfunc Ok() {}\n")
	write("pkg/clean_test.go", "//go:build integration\n\npackage pkg\n")
	write(".hidden/ignored.go", "package ignored\n\n// comment inside hidden dir\n")
	write("vendor/ignored.go", "package ignored\n\n// comment inside vendor dir\n")

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })

	if err := checkGoTree(root); err != nil {
		t.Fatalf("clean tree rejected: %v", err)
	}

	write("pkg/clean.go", "package pkg\n\n// Unexported comment not allowed.\nfunc ok() {}\n")
	err = checkGoTree(root)
	if err == nil || !strings.Contains(err.Error(), "pkg/clean.go:3: non-directive comment not allowed in handwritten Go") {
		t.Fatalf("checkGoTree() = %v, want comment rejection for pkg/clean.go:3", err)
	}
}
