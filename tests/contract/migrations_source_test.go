package contract_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	migrationFilePattern = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)
	noTxForbiddenSQL     = regexp.MustCompile(`(?i)\b(BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|ABORT|SAVEPOINT|RELEASE|END|PREPARE\s+TRANSACTION)\b`)
	singleQuotedSQL      = regexp.MustCompile(`'(?:''|[^'])*'`)
)

func validateMigrationPolicy(data []byte) error {
	if bytes.IndexByte(data, 0) >= 0 {
		return errors.New("contains NUL byte")
	}
	var up, noTx, hasSQL bool
	var outsideTx strings.Builder
	for raw := range bytes.Lines(data) {
		line := strings.TrimSpace(string(raw))
		switch line {
		case "-- +goose Up":
			up = true
		case "-- +goose NO TRANSACTION":
			if up || noTx {
				return errors.New("NO TRANSACTION must appear once before Up")
			}
			noTx = true
		case "-- +goose StatementBegin", "-- +goose StatementEnd":
			if noTx {
				return errors.New("statement blocks require a transactional migration")
			}
		default:
			if strings.Contains(strings.ToLower(line), "+goose") {
				return errors.New("unsupported migration directive")
			}
			if line == "" || strings.HasPrefix(line, "--") {
				continue
			}
			hasSQL = true
			if noTx {
				sql, _, _ := strings.Cut(singleQuotedSQL.ReplaceAllString(line, "''"), "--")
				outsideTx.WriteString(sql)
				outsideTx.WriteByte('\n')
			}
		}
	}
	if noTxForbiddenSQL.MatchString(outsideTx.String()) {
		return errors.New("transaction control in NO TRANSACTION migration")
	}
	if !hasSQL {
		return errors.New("empty migration")
	}
	return nil
}

func TestRepositoryMigrationSourcesContract(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}

	for _, base := range []string{"examples", "tests", "internal/platform"} {
		var previous string
		err := filepath.WalkDir(filepath.Join(root, base), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			switch {
			case filepath.Base(filepath.Dir(path)) == "migrations":
				match := migrationFilePattern.FindStringSubmatch(d.Name())
				if match == nil || !d.Type().IsRegular() {
					return fmt.Errorf("%s: expected a regular file named 00001_name.sql", path)
				}
				if match[1] == "00000" || match[1] == previous {
					return fmt.Errorf("%s: invalid or duplicate migration version", path)
				}
				previous = match[1]
			case d.Name() == "migrations":
				if !d.IsDir() {
					return fmt.Errorf("%s: expected a migration directory", path)
				}
				entries, err := os.ReadDir(path)
				if err != nil {
					return err
				}
				if len(entries) == 0 {
					return fmt.Errorf("%s: empty migration directory", path)
				}
				previous = ""
				return nil
			case !strings.HasSuffix(path, ".sql") || d.IsDir():
				return nil
			case !d.Type().IsRegular():
				return fmt.Errorf("%s: expected a regular SQL file", path)
			case !migrationFilePattern.MatchString(d.Name()):
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if err := validateMigrationPolicy(data); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestMigrationPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		sql     string
		wantErr bool
	}{
		{"valid_tx", "-- +goose Up\nCREATE TABLE app.t (id bigint PRIMARY KEY);\n", false},
		{"valid_statement_block", "-- +goose Up\n-- +goose StatementBegin\nDO $$ BEGIN END $$;\n-- +goose StatementEnd\n", false},
		{"valid_no_tx", "-- +goose NO TRANSACTION\n-- +goose Up\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx ON app.t (id) WHERE status <> 'begin';\n", false},
		{"has_down", "-- +goose Up\nSELECT 1;\n-- +goose Down\nDROP TABLE app.t;\n", true},
		{"environment_substitution", "-- +goose Up\n-- +goose ENVSUB ON\nSELECT 1;\n", true},
		{"begin_in_no_tx", "-- +goose NO TRANSACTION\n-- +goose Up\nBEGIN;\nCREATE INDEX CONCURRENTLY idx ON app.t (id);\nCOMMIT;\n", true},
		{"rollback_in_no_tx", "-- +goose NO TRANSACTION\n-- +goose Up\nROLLBACK;\n", true},
		{"no_tx_after_up", "-- +goose Up\n-- +goose NO TRANSACTION\nCREATE INDEX CONCURRENTLY idx ON app.t (id);\n", true},
		{"empty_up", "-- +goose Up\n-- only comment\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateMigrationPolicy([]byte(tc.sql))
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateMigrationPolicy(%s) err=%v, wantErr=%t", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestMigrationsScriptContract(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	runScript := func(t *testing.T, args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "bash", append([]string{"dev/migrations.sh"}, args...)...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	listFiles := func(t *testing.T, dir string) []string {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
			data, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err := validateMigrationPolicy(data); err != nil {
				t.Fatalf("%s failed policy: %v", e.Name(), err)
			}
		}
		return names
	}

	for _, tc := range []struct {
		name     string
		features []string
		want     []string
	}{
		{"all_app_and_worker_presets", []string{"receipts", "sessions", "inbox", "mail-app", "mail-worker", "exports"}, []string{
			"00001_receipts.sql", "00002_sessions.sql", "00003_grant_sessions.sql", "00004_inbox.sql",
			"00005_river.sql", "00006_enqueue_app.sql", "00007_mail.sql", "00008_mail_app.sql", "00009_mail_worker.sql", "00010_exports.sql",
		}},
		{"jobs_worker", []string{"jobs-worker"}, []string{"00001_river.sql"}},
		{"jobs_app", []string{"jobs-app"}, []string{"00001_river.sql", "00002_enqueue_app.sql"}},
		{"mail_status", []string{"mail-status"}, []string{"00001_mail.sql", "00002_mail_status.sql"}},
		{"webhooks", []string{"webhooks"}, []string{"00001_river.sql", "00002_enqueue_app.sql", "00003_webhooks.sql", "00004_webhook_redrive.sql"}},
		{"mail_resend_delivery", []string{"mail-resend-delivery"}, []string{
			"00001_river.sql", "00002_enqueue_app.sql", "00003_mail.sql", "00004_mail_app.sql",
			"00005_webhooks.sql", "00006_webhook_redrive.sql", "00007_resend_delivery.sql", "00008_resend_delivery_status.sql",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "migrations")
			if out, err := runScript(t, append([]string{"add", dir + "/"}, tc.features...)...); err != nil {
				t.Fatalf("add %v failed: %v\n%s", tc.features, err, out)
			}
			if got := listFiles(t, dir); !slices.Equal(got, tc.want) {
				t.Fatalf("files = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("append_mail_to_jobs", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		if out, err := runScript(t, "add", dir, "jobs-app"); err != nil {
			t.Fatalf("add jobs: %v\n%s", err, out)
		}
		grant := filepath.Join(dir, "00002_enqueue_app.sql")
		original, err := os.ReadFile(grant)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(grant, []byte("-- +goose Up\nSELECT 1;\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if out, err := runScript(t, "add", dir, "sessions", "mail-app"); err == nil || !strings.Contains(out, "00002_enqueue_app.sql") {
			t.Fatalf("expected conflicting grant: %v\n%s", err, out)
		}
		if got := listFiles(t, dir); !slices.Equal(got, []string{"00001_river.sql", "00002_enqueue_app.sql"}) {
			t.Fatalf("partial append on conflict: %v", got)
		}
		if err := os.WriteFile(grant, original, 0o600); err != nil {
			t.Fatal(err)
		}
		if out, err := runScript(t, "add", dir, "mail-app"); err != nil {
			t.Fatalf("add mail: %v\n%s", err, out)
		}
		if got := listFiles(t, dir); !slices.Equal(got, []string{"00001_river.sql", "00002_enqueue_app.sql", "00003_mail.sql", "00004_mail_app.sql"}) {
			t.Fatalf("unexpected history: %v", got)
		}
	})

	t.Run("grants_require_earlier_tables", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct{ feature, grant, path string }{
			{"sessions", "grant_sessions", "identity/browser/grant_app.sql"},
			{"jobs-app", "enqueue_app", "jobs/jobsmigrate/enqueue_app.sql"},
			{"mail-app", "mail_app", "mail/mailenqueue/enqueue_app.sql"},
			{"mail-worker", "mail_worker", "mail/mailenqueue/enqueue_worker.sql"},
			{"mail-status", "mail_status", "mail/mailstate/acceptance.sql"},
			{"webhooks", "webhooks", "webhook/ingest/schema.sql"},
			{"webhooks", "webhook_redrive", "webhook/ingest/redrive.sql"},
			{"mail-resend-delivery", "resend_delivery", "mail/resenddelivery/schema/schema.sql"},
			{"mail-resend-delivery", "resend_delivery_status", "mail/resenddelivery/schema/status.sql"},
		} {
			t.Run(tc.feature+"/"+tc.grant, func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				sql, err := os.ReadFile(filepath.Join(root, "internal", "platform", tc.path))
				if err != nil {
					t.Fatal(err)
				}
				file := "00002_" + tc.grant + ".sql"
				if err := os.WriteFile(filepath.Join(dir, file), sql, 0o600); err != nil {
					t.Fatal(err)
				}
				if out, err := runScript(t, "add", dir, tc.feature); err == nil || !strings.Contains(out, file) {
					t.Errorf("accepted grant before table for %s: %v\n%s", tc.feature, err, out)
				}
				if got := listFiles(t, dir); !slices.Equal(got, []string{file}) {
					t.Errorf("changed invalid history for %s: %v", tc.feature, got)
				}
			})
		}
	})

	t.Run("add_second_mail_producer", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		for _, feature := range []string{"mail-worker", "mail-app"} {
			if out, err := runScript(t, "add", dir, feature); err != nil {
				t.Fatalf("add %s: %v\n%s", feature, err, out)
			}
		}
		if got := listFiles(t, dir); !slices.Equal(got, []string{"00001_river.sql", "00002_mail.sql", "00003_mail_worker.sql", "00004_enqueue_app.sql", "00005_mail_app.sql"}) {
			t.Fatalf("unexpected history: %v", got)
		}
	})

	t.Run("upgrade_mail_status_to_resend_delivery", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		for _, feature := range []string{"mail-app", "mail-status", "mail-resend-delivery"} {
			if out, err := runScript(t, "add", dir, feature); err != nil {
				t.Fatalf("add %s: %v\n%s", feature, err, out)
			}
		}
		want := []string{
			"00001_river.sql", "00002_enqueue_app.sql", "00003_mail.sql", "00004_mail_app.sql",
			"00005_mail_status.sql", "00006_webhooks.sql", "00007_webhook_redrive.sql",
			"00008_resend_delivery.sql", "00009_resend_delivery_status.sql",
		}
		if got := listFiles(t, dir); !slices.Equal(got, want) {
			t.Fatalf("unexpected history: %v, want %v", got, want)
		}
	})

	t.Run("refuses_duplicates_and_invalid_history", func(t *testing.T) {
		t.Parallel()
		t.Run("duplicates_and_unknown", func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "migrations")
			if out, err := runScript(t, "add", dir, "receipts"); err != nil {
				t.Fatalf("initial add failed: %v\n%s", err, out)
			}
			if out, err := runScript(t, "add", dir, "receipts"); err == nil {
				t.Fatalf("duplicate by name accepted: %s", out)
			}
			if err := os.Rename(filepath.Join(dir, "00001_receipts.sql"), filepath.Join(dir, "00001_custom.sql")); err != nil {
				t.Fatal(err)
			}
			if out, err := runScript(t, "add", dir, "receipts"); err == nil {
				t.Fatalf("duplicate by content accepted: %s", out)
			}
			if out, err := runScript(t, "add", dir, "unknown-feature"); err == nil {
				t.Fatalf("unknown feature accepted: %s", out)
			}
			if out, err := runScript(t, "check", t.TempDir()); err == nil {
				t.Fatalf("empty check directory accepted: %s", out)
			}
		})
		for _, bad := range []struct {
			name  string
			setup func(*testing.T, string) error
		}{
			{"invalid_name", func(_ *testing.T, d string) error {
				return os.WriteFile(filepath.Join(d, "bad.sql"), []byte("-- +goose Up\nSELECT 1;\n"), 0o600)
			}},
			{"dotfile", func(_ *testing.T, d string) error {
				return os.WriteFile(filepath.Join(d, ".DS_Store"), []byte("x"), 0o600)
			}},
			{"empty_file", func(_ *testing.T, d string) error {
				return os.WriteFile(filepath.Join(d, "00001_empty.sql"), nil, 0o600)
			}},
			{"zero_version", func(_ *testing.T, d string) error {
				return os.WriteFile(filepath.Join(d, "00000_zero.sql"), []byte("-- +goose Up\nSELECT 1;\n"), 0o600)
			}},
			{"duplicate_version", func(_ *testing.T, d string) error {
				if err := os.WriteFile(filepath.Join(d, "00001_a.sql"), []byte("-- +goose Up\nSELECT 1;\n"), 0o600); err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(d, "00001_b.sql"), []byte("-- +goose Up\nSELECT 1;\n"), 0o600)
			}},
			{"symlink", func(t *testing.T, d string) error {
				target := filepath.Join(t.TempDir(), "real.sql")
				if err := os.WriteFile(target, []byte("-- +goose Up\nSELECT 1;\n"), 0o600); err != nil {
					return err
				}
				return os.Symlink(target, filepath.Join(d, "00001_link.sql"))
			}},
		} {
			t.Run(bad.name, func(t *testing.T) {
				t.Parallel()
				badDir := t.TempDir()
				if err := bad.setup(t, badDir); err != nil {
					t.Fatal(err)
				}
				if out, err := runScript(t, "add", badDir, "inbox"); err == nil {
					t.Errorf("add accepted %s: %s", bad.name, out)
				}
				if out, err := runScript(t, "check", badDir); err == nil {
					t.Errorf("check accepted %s: %s", bad.name, out)
				}
			})
		}
	})
}
