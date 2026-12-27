//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/s3store"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/seaweed"
)

func TestSignedActAdoption(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join("..", "..", file)))
	}
	adoptiontest.CopyTreeSkipTests(t, "../../internal/platform", filepath.Join(dir, "internal", "platform"), map[string]bool{"testdata": true})
	adoptiontest.CopyTreeSkip(t, "testdata/acts", filepath.Join(dir, "acts"), nil)
	rewriteProductModule(t, dir, "example.org/workshop")
	assertNoTemplateReferences(t, dir)
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./internal/platform/fileflow"))
	adoptiontest.Paths(deps).Reject(t, "github.com/riverqueue/", "github.com/jackc/pgx/", "github.com/nats-io/")
	db := pgtest.StartFrom(t, dir)
	db.Prepare(t, "workshop", "app")
	ctx := t.Context()
	migrator, err := pgx.Connect(ctx, db.DSN("workshop_migrator"))
	check(t, err)
	defer func() { check(t, migrator.Close(ctx)) }()
	_, err = migrator.Exec(ctx, `
 CREATE TABLE app.act (
    object_key text PRIMARY KEY, signed boolean NOT NULL, employee text NOT NULL, visible boolean NOT NULL
 );
 INSERT INTO app.act VALUES ('attachments/acts/1',false,'sam',true);
 GRANT SELECT, UPDATE(signed) ON app.act TO workshop_app;`)
	check(t, err)
	bucket := seaweed.Start(t)
	var lost, revoked atomic.Bool
	api := bucket.Proxy(t, func(res *http.Response) error {
		switch {
		case res.Request.Method == http.MethodPut && !lost.Swap(true):
			return errors.New("lost reply")
		case res.Request.Method == http.MethodGet && !revoked.Load():
			tag, err := migrator.Exec(ctx, "UPDATE app.act SET visible=false WHERE signed")
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 1 {
				revoked.Store(true)
			}
		}
		return nil
	})
	config := func(role, access, secret, endpoint, ca string) s3store.Config {
		path := filepath.Join(dir, role)
		check(t, os.WriteFile(path+".access", []byte(access), 0o600))
		check(t, os.WriteFile(path+".secret", []byte(secret), 0o600))
		return s3store.Config{Endpoint: endpoint, CAFile: ca, AccessKeyIDFile: path + ".access", SecretAccessKeyFile: path + ".secret", Bucket: seaweed.Bucket, Region: seaweed.Region, RequestTimeoutMillis: 1500}
	}
	cfg := map[string]any{
		"API": config("api", bucket.API.AccessKeyID, bucket.API.SecretAccessKey, api.Endpoint, api.CAFile),
		"App": db.Config("workshop_app"),
	}
	for _, restart := range []bool{false, true} {
		cfg["Restart"] = restart
		raw, err := json.Marshal(cfg)
		check(t, err)
		check(t, os.WriteFile(filepath.Join(dir, "acts", "config.json"), raw, 0o600))
		adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "-race", "-tags=integration", "./acts"}, adoptiontest.RequiredTest{Package: "example.org/workshop/acts", Test: "TestSignedAct"})
		if !lost.Load() || !revoked.Load() {
			t.Fatal("missing lost PUT or in-flight revocation")
		}
		_, err = migrator.Exec(ctx, "UPDATE app.act SET visible=true")
		check(t, err)
	}
}
