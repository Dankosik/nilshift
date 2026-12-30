//go:build integration

package adoption_test

import (
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestProtectedWriteAdoption(t *testing.T) {
	_, dir := prepareProduct(t, productSpec{
		module: "example.org/library",
		src:    "testdata/bookmarks",
		dst:    "bookmarks",
	})

	db := pgtest.Start(t)
	db.Prepare(t, "library", "app")
	ctx := t.Context()
	owner, err := pgx.Connect(ctx, db.DSN("library_migrator"))
	check(t, err)
	defer func() { check(t, owner.Close(ctx)) }()
	_, err = owner.Exec(ctx, `
		CREATE TABLE app.readers (issuer text, subject text, PRIMARY KEY (issuer, subject));
		CREATE TABLE app.bookmarks (
			id uuid PRIMARY KEY DEFAULT gen_random_uuid(), issuer text NOT NULL, subject text NOT NULL,
			request_key uuid NOT NULL, title text NOT NULL, UNIQUE (issuer, subject, request_key)
		);
		GRANT SELECT ON app.readers TO library_app;
		GRANT SELECT, INSERT ON app.bookmarks TO library_app;`)
	check(t, err)
	writeRoleConfigs(t, db, "library", filepath.Join(dir, "bookmarks"), "app", "migrator")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-tags=integration", "./bookmarks"},
		adoptiontest.RequiredTest{Package: "example.org/library/bookmarks", Test: "TestBookmark"})
}
