package pgview_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/pgview"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/sharedread"
)

func TestReserve(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://localhost:1/test?pool_max_conns=1&pool_min_conns=0")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	_, err = proc.Assemble(func(life *proc.Scope) error {
		_, err := pgview.Attach(life, nil, -1)
		if _, diagnosed := configerr.Details(err); diagnosed || !errors.Is(err, sharedread.ErrConfig) {
			t.Errorf("missing pool: %v", err)
		}
		_, err = pgview.Attach(life, pool, -1)
		want := configerr.Detail{Component: "pgview", Field: "Reserve", Reason: "out_of_range"}
		if detail, ok := configerr.Details(err); !ok || detail != want || !errors.Is(err, sharedread.ErrConfig) {
			t.Errorf("negative reserve: %v", err)
		}
		_, err = pgview.Attach(life, pool, 2)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
