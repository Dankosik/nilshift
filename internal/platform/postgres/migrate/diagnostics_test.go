package migrate

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3"

	"example.com/backend/internal/platform/postgres"
)

func TestFailureDiagnostic(t *testing.T) {
	const canary = "redaction-canary-secret"
	pgErr := func(severity, code string) *pgconn.PgError {
		return &pgconn.PgError{
			SeverityUnlocalized: severity,
			Code:                code,
			Message:             canary,
			Detail:              canary,
			Hint:                canary,
			TableName:           canary,
		}
	}
	partial := func(version int64, err error) *goose.PartialError {
		return &goose.PartialError{
			Failed: &goose.MigrationResult{
				Source: &goose.Source{Version: version},
			},
			Err: err,
		}
	}
	unlockFail := stageError{stage: "unlock", err: errSession}

	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{
			name: "history",
			err:  fmt.Errorf("checksum mismatch: %w", ErrHistory),
			want: "migration_history",
		},
		{
			name: "history_with_sqlstate",
			err:  withSQLState(fmt.Errorf("read applied checksums: %w", ErrHistory), pgErr("ERROR", "42501")),
			want: "migration_history sqlstate=42501",
		},
		{
			name: "history_inside_goose",
			err:  stageError{stage: "goose", err: partial(2, withSQLState(ErrHistory, pgErr("ERROR", "42501")))},
			want: "migration_history stage=goose version=2 sqlstate=42501",
		},
		{
			name: "history_inside_goose_with_rollback_failure",
			err:  stageError{stage: "goose", err: partial(2, errors.Join(withSQLState(ErrHistory, pgErr("ERROR", "42501")), errRollback))},
			want: "migration_history stage=goose version=2 sqlstate=42501 cleanup=migration_session",
		},
		{
			name: "postcondition_with_rollback_failure",
			err:  errors.Join(postconditionError{source: "Base.VerifySQL", cause: "expected true"}, errRollback),
			want: `migration_postconditions check=Base.VerifySQL cause="expected true" cleanup=migration_session`,
		},
		{
			name: "postcondition_with_detail_and_sqlstate",
			err:  withSQLState(postconditionError{source: "Base.VerifySQL", cause: "query failed"}, pgErr("ERROR", "42P01")),
			want: `migration_postconditions check=Base.VerifySQL cause="query failed" sqlstate=42P01`,
		},
		{
			name: "postcondition_with_unlock_failure",
			err: unlockError{
				primary: withSQLState(postconditionError{source: "Base.VerifySQL", cause: "query failed"}, pgErr("ERROR", "42P01")),
				unlock:  unlockFail,
			},
			want: `migration_postconditions check=Base.VerifySQL cause="query failed" sqlstate=42P01 cleanup=migration_session`,
		},
		{
			name: "postcondition_bare",
			err:  ErrPostconditions,
			want: "migration_postconditions",
		},
		{
			name: "timeout",
			err:  stageError{stage: "lock", err: context.DeadlineExceeded},
			want: "migration_timeout stage=lock",
		},
		{
			name: "timeout_precedes_target",
			err:  errors.Join(context.DeadlineExceeded, postgres.ErrTarget),
			want: "migration_timeout",
		},
		{
			name: "timeout_precedes_config",
			err:  errors.Join(context.DeadlineExceeded, postgres.ErrConfig),
			want: "migration_timeout",
		},
		{
			name: "session_lock_with_sqlstate",
			err:  stageError{stage: "lock", err: withSQLState(errSession, pgErr("ERROR", "42501"))},
			want: "migration_session stage=lock sqlstate=42501",
		},
		{
			name: "session_unlock_standalone",
			err:  stageError{stage: "unlock", err: withSQLState(errSession, pgErr("ERROR", "42501"))},
			want: "migration_session stage=unlock sqlstate=42501",
		},
		{
			name: "session_with_unlock_failure",
			err: unlockError{
				primary: errSession,
				unlock:  unlockFail,
			},
			want: "migration_session cleanup=migration_session",
		},
		{
			name: "config_error",
			err:  stageError{stage: "connect", err: fmt.Errorf("bad address %s: %w", canary, postgres.ErrConfig)},
			want: "postgres_config",
		},
		{
			name: "target_before_lock",
			err:  stageError{stage: "connect", err: postgres.ErrTarget},
			want: "postgres_target",
		},
		{
			name: "sources",
			err:  fmt.Errorf("bad file %s: %w", canary, ErrSources),
			want: "migration_sources",
		},
		{
			name: "lost_session_target_during_goose",
			err: unlockError{
				primary: stageError{stage: "goose", err: postgres.ErrTarget},
				unlock:  unlockFail,
			},
			want: "migration_session stage=goose cleanup=migration_session",
		},
		{
			name: "lost_session_fatal_during_goose",
			err: unlockError{
				primary: stageError{stage: "goose", err: partial(2, pgErr("FATAL", "57P01"))},
				unlock:  unlockFail,
			},
			want: "migration_session stage=goose version=2 sqlstate=57P01 cleanup=migration_session",
		},
		{
			name: "ordinary_goose_error_with_unlock_failure",
			err: unlockError{
				primary: stageError{stage: "goose", err: partial(2, pgErr("ERROR", "42703"))},
				unlock:  unlockFail,
			},
			want: "migration_failed stage=goose version=2 sqlstate=42703 cleanup=migration_session",
		},
		{
			name: "connect_auth_error",
			err:  stageError{stage: "connect", err: pgErr("FATAL", "28P01")},
			want: "migration_failed stage=connect sqlstate=28P01",
		},
		{
			name: "river_error",
			err:  stageError{stage: "river", err: pgErr("ERROR", "42501")},
			want: "migration_failed stage=river sqlstate=42501",
		},
		{
			name: "goose_partial_without_failed_result",
			err:  stageError{stage: "goose", err: &goose.PartialError{Err: pgErr("ERROR", "42703")}},
			want: "migration_failed stage=goose sqlstate=42703",
		},
		{
			name: "goose_partial_without_source",
			err:  stageError{stage: "goose", err: &goose.PartialError{Failed: &goose.MigrationResult{}, Err: pgErr("ERROR", "42703")}},
			want: "migration_failed stage=goose sqlstate=42703",
		},
		{
			name: "partial_error_on_non_goose_stage",
			err:  stageError{stage: "river", err: partial(9, pgErr("ERROR", "42501"))},
			want: "migration_failed stage=river sqlstate=42501",
		},
		{
			name: "invalid_sqlstate_omitted",
			err:  stageError{stage: "goose", err: pgErr("ERROR", "4270x")},
			want: "migration_failed stage=goose",
		},
		{
			name: "short_sqlstate_omitted",
			err:  stageError{stage: "goose", err: pgErr("ERROR", "4270")},
			want: "migration_failed stage=goose",
		},
		{
			name: "typed_nil_pg_error_with_unlock_failure",
			err: unlockError{
				primary: stageError{stage: "goose", err: (*pgconn.PgError)(nil)},
				unlock:  unlockFail,
			},
			want: "migration_failed stage=goose cleanup=migration_session",
		},
		{
			name: "unknown_error",
			err:  errors.New(canary),
			want: "migration_failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := failureDiagnostic(tc.err)
			if got != tc.want {
				t.Fatalf("failureDiagnostic() = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, canary) {
				t.Fatalf("diagnostic exposed secret canary: %q", got)
			}
		})
	}
}

func TestDiagnosticWrappersAndRedaction(t *testing.T) {
	const canary = "secret-column-canary"
	driverErr := &pgconn.PgError{Code: "42P01", Message: canary}

	redacted := withSQLState(ErrHistory, driverErr)
	if !errors.Is(redacted, ErrHistory) {
		t.Fatalf("withSQLState lost ErrHistory: %v", redacted)
	}
	if _, leaked := errors.AsType[*pgconn.PgError](redacted); leaked {
		t.Fatal("withSQLState retained raw PgError")
	}
	if got := redacted.Error(); got != "migration_history sqlstate=42P01" || strings.Contains(got, canary) {
		t.Fatalf("withSQLState Error() = %q", got)
	}

	plain := withSQLState(ErrHistory, errors.New(canary))
	if !errors.Is(plain, ErrHistory) || sqlState(plain) != "" || plain.Error() != ErrHistory.Error() {
		t.Fatalf("withSQLState without SQLSTATE = %v, want %v", plain, ErrHistory)
	}

	staged := stageError{stage: "river", err: driverErr}
	if got := staged.Error(); got != "migration_failed stage=river sqlstate=42P01" || strings.Contains(got, canary) {
		t.Fatalf("stageError.Error() = %q", got)
	}
	if !errors.Is(staged, driverErr) {
		t.Fatal("stageError failed to unwrap underlying cause")
	}

	unlocked := unlockError{primary: ErrPostconditions, unlock: errSession}
	if !errors.Is(unlocked, ErrPostconditions) || !errors.Is(unlocked, errSession) {
		t.Fatal("unlockError failed to unwrap both errors")
	}
	if got := unlocked.Error(); got != "migration_postconditions cleanup=migration_session" {
		t.Fatalf("unlockError.Error() = %q", got)
	}

	post := postconditionError{source: "app_indexes", cause: "invalid index in app schema"}
	if !errors.Is(post, ErrPostconditions) {
		t.Fatal("postconditionError failed to unwrap ErrPostconditions")
	}
	if got := post.Error(); got != "app_indexes: invalid index in app schema: migration_postconditions" {
		t.Fatalf("postconditionError.Error() = %q", got)
	}
}
