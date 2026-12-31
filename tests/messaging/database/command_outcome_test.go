//go:build integration

package database_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestCommandRequiredEffectOutcome(t *testing.T) {
	pg := pgtest.Start(t)
	pg.Prepare(t, "reservations", "app")
	observer := connect(t, pg.AdminDSN("reservations"))
	sql(t, observer, platformSchema(t, "idempotency", "schema.sql"))
	sql(t, observer, `CREATE TABLE app.reservations (id uuid PRIMARY KEY, quantity int NOT NULL);
		CREATE TABLE app.quota (principal_id uuid PRIMARY KEY, used int NOT NULL);
		GRANT SELECT, INSERT ON app.reservations TO reservations_app;
		GRANT SELECT, UPDATE (used) ON app.quota TO reservations_app`)
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: openPool(t, pg, "reservations_app")})
	reserve := command.JSON[int, string]{
		Operation: "reserve",
		Format:    idempotency.JSON[int, string]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
		Equal:     command.EqualValues[int],
	}
	principal := uuid.New().String()
	attempt := command.Attempt[int, string]{
		TenantID: uuid.New().String(), PrincipalID: principal, Key: uuid.New().String(),
		Intent: 7, Candidate: uuid.New().String(),
		ApplyTx: func(ctx context.Context, tx pgx.Tx, quantity int, id string, _ time.Time) error {
			if _, err := tx.Exec(ctx, "INSERT INTO app.reservations VALUES ($1,$2)", id, quantity); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, "UPDATE app.quota SET used=used+$1 WHERE principal_id=$2", quantity, principal)
			if err == nil && tag.RowsAffected() == 0 {
				err = command.ErrDenied
			}
			return command.Required(err)
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, id string) (int, error) {
			var quantity int
			err := q.QueryRow(ctx, `SELECT quantity FROM app.reservations WHERE id=$1
				AND EXISTS (SELECT FROM app.quota WHERE principal_id=$2)`, id, principal).Scan(&quantity)
			if errors.Is(err, pgx.ErrNoRows) {
				return 0, command.ErrDenied
			}
			return quantity, err
		},
	}

	reader := oteltest.RecordMetrics(t)
	ctx := t.Context()
	got, err := reserve.Do(ctx, db, attempt)
	if !errors.Is(err, command.ErrEffectFailed) || !errors.Is(err, command.ErrDenied) || got != (command.Result[string]{}) {
		t.Fatalf("failed reservation returned %+v, %v", got, err)
	}
	assert(t, observer, "SELECT NOT EXISTS(TABLE app.reservations) AND NOT EXISTS(TABLE app.request_receipt)")
	w := httptest.NewRecorder()
	pghttp.Problems(nil)(ctx, w, err)
	if w.Code != http.StatusForbidden {
		t.Fatalf("required denial returned HTTP %d", w.Code)
	}
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("operation outcomes = %v", points)
	}
	if out, _ := points[0].Attributes.Value("op_outcome"); out.AsString() != "aborted" {
		t.Fatalf("required denial counted as %v", out)
	}

	mapped := db
	mapped.MapError = func(_ context.Context, err error) postgres.Result {
		if errors.Is(err, command.ErrDenied) {
			return postgres.Result{Outcome: "denied", Cause: "denied", Err: command.ErrDenied}
		}
		return postgres.Result{Outcome: "failed", Cause: "failed", Err: err}
	}
	got, err = reserve.Do(ctx, mapped, attempt)
	if !errors.Is(err, command.ErrDenied) || got != (command.Result[string]{}) {
		t.Fatalf("mapped denial returned %+v, %v", got, err)
	}
	points = oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
	if len(points) != 1 || points[0].Value != 2 {
		t.Fatalf("error translation changed the aborted outcome: %v", points)
	}

	_, err = observer.Exec(ctx, "INSERT INTO app.quota VALUES ($1,0)", principal)
	check(t, err)
	id := attempt.Candidate
	for _, replay := range []bool{false, true} {
		got, err := reserve.Do(ctx, db, attempt)
		check(t, err)
		if got.Status() != http.StatusCreated || got.Replayed() != replay || got.Body() != id {
			t.Fatalf("replay=%t returned %+v", replay, got)
		}
		attempt.Candidate = uuid.New().String()
	}
	assertSQL(t, ctx, observer, `SELECT (SELECT count(*)=1 FROM app.request_receipt)
		AND (SELECT count(*)=1 FROM app.reservations) AND (SELECT used=7 FROM app.quota WHERE principal_id=$1)`, principal)
}
