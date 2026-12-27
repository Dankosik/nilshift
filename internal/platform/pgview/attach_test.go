package pgview_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/pgview"
	"example.com/backend/internal/platform/proc"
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
		if _, err := pgview.Attach(life, nil, 2); err == nil {
			t.Error("nil pool accepted")
		}
		if _, err := pgview.Attach(life, pool, -1); err == nil {
			t.Error("negative reserve accepted")
		}
		_, err := pgview.Attach(life, pool, 2)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
