package app_test

import (
	"errors"
	"os"
	"strings"
	"testing"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/tests/integration/attachments/internal/app"
)

func TestUploadAdmissionRequiresExplicitChoice(t *testing.T) {
	data, err := os.ReadFile("../../cmd/api/attachments.yaml")
	if err != nil {
		t.Fatal(err)
	}
	file := t.TempDir() + "/attachments.yaml"
	for _, setting := range []string{"", "AcceptUploads:", "AcceptUploads: null", "AcceptUploads: false", "AcceptUploads: true"} {
		input := strings.Replace(string(data), "AcceptUploads: true", setting, 1)
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := service.Load[app.Config](file)
		if setting == "AcceptUploads: true" || setting == "AcceptUploads: false" {
			if err != nil {
				t.Errorf("%q rejected: %v", setting, err)
			}
		} else if detail, ok := configerr.Details(err); !ok || detail.Field != "AcceptUploads" || detail.Reason != "required" {
			t.Errorf("%q: expected required admission setting, got %v", setting, err)
		}
	}
}

func TestUploadRequiresTimeBeforeFinalWrite(t *testing.T) {
	cfg, err := service.Load[app.Config]("../../cmd/api/attachments.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Postgres = postgres.Config{}
	cfg.TimeoutMillis = 1400
	if err := bearerapi.RunPrepared(t.Context(), app.Options(), cfg, app.Prepare); !errors.Is(err, bearerapi.ErrConfig) {
		t.Fatalf("no time for upload: %v", err)
	}
	cfg.TimeoutMillis++
	if err := bearerapi.RunPrepared(t.Context(), app.Options(), cfg, app.Prepare); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("positive upload window: %v", err)
	}
}

func TestUploadLifetimeConfiguration(t *testing.T) {
	cfg, err := service.Load[app.Config]("../../cmd/api/attachments.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.UploadLifetimeSeconds = 1
	if err := cfg.Validate(); err != nil {
		t.Fatalf("positive lifetime: %v", err)
	}
	for _, invalid := range []int32{0, -1} {
		cfg.UploadLifetimeSeconds = invalid
		err := bearerapi.RunPrepared(t.Context(), app.Options(), cfg, app.Prepare)
		phase, cause := pgapi.Failure(err)
		if !errors.Is(err, bearerapi.ErrConfig) || phase != "startup" ||
			cause != "configuration_invalid component=api field=UploadLifetimeSeconds reason=out_of_range" {
			t.Fatalf("lifetime %d: unexpected startup failure %q %q", invalid, phase, cause)
		}
	}
}

func TestStorageConfiguration(t *testing.T) {
	cfg, err := service.Load[app.Config]("../../cmd/api/attachments.yaml")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.S3.AccessKeyIDFile = dir + "/access"
	cfg.S3.SecretAccessKeyFile = dir + "/secret"
	cfg.S3.CAFile = "system"
	cfg.S3.Endpoint = "https://127.0.0.1:1"
	mount := func() error {
		resources, err := proc.Assemble(func(scope *proc.Scope) error {
			_, err := app.Prepare(cfg, scope)
			return err
		})
		if err == nil {
			err = resources.CheckAccess(t.Context())
		}
		return errors.Join(err, resources.Close(t.Context()))
	}
	if err := os.WriteFile(cfg.S3.AccessKeyIDFile, []byte("access"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkSecret := func(reason string) {
		t.Helper()
		err := mount()
		d, ok := configerr.Details(err)
		if !errors.Is(err, bearerapi.ErrConfig) || !ok || d.Component != "s3store" || d.Field != "SecretAccessKeyFile" || d.Reason != reason {
			t.Fatalf("want safe storage secret failure %s, got %v", reason, err)
		}
	}
	checkSecret("unreadable")
	if err := os.WriteFile(cfg.S3.SecretAccessKeyFile, []byte("bad\nsecret"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkSecret("invalid")
	if err := os.WriteFile(cfg.S3.SecretAccessKeyFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mount(); err != nil {
		t.Fatal(err)
	}
}
