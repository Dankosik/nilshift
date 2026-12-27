package contract_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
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
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}

	for _, base := range []string{"examples", "tests/fixtures", "internal/platform"} {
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
			err := validateMigrationPolicy([]byte(tc.sql))
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateMigrationPolicy(%s) err=%v, wantErr=%t", tc.name, err, tc.wantErr)
			}
		})
	}
}
