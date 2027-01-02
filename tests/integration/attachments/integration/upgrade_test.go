//go:build integration

package integration_test

import (
	"crypto/rand"
	"encoding/json/v2"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments"
)

func testUpgradeObjects(t *testing.T, cluster *pgtest.Cluster, bucket *seaweed.Server) {
	ctx := t.Context()
	operatorDB := database{cluster, connect(t, cluster.AdminDSN("postgres"))}
	for _, name := range []string{"attachments", "verified_copy", "confirmed_copy", "isolated_copy"} {
		operatorDB.exec(t, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	}
	operatorDB.exec(t, "DROP ROLE IF EXISTS attachments_app, attachments_worker, attachments_migrator")
	cluster.Prepare(t, "attachments", "app,worker")
	db := database{cluster, connect(t, cluster.AdminDSN("attachments"))}
	old := attachments.Migrations()
	files := fstest.MapFS{}
	for _, name := range []string{"00001_receipts.sql", "00002_attachments.sql", "00003_river.sql"} {
		data, err := fs.ReadFile(old.Base.FS, "migrations/"+name)
		check(t, err)
		files[name] = &fstest.MapFile{Data: data}
	}
	old.Base = migrate.Input{FS: files}
	old.River.Privileges = migrate.Check{Name: "legacy.cleanup", Requires: "worker", SQL: "SELECT has_table_privilege('attachments_worker','app.river_job','DELETE')"}
	old.Config = cluster.Config("attachments_migrator")
	_, err := migrate.Run(ctx, old)
	check(t, err)
	operator := bucket.Client(bucket.Operator)
	source := "old-private"
	_, err = operator.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &source})
	check(t, err)
	_, err = operator.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: &source, VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
	check(t, err)
	file := object{key: "attachments/" + rand.Text(), body: "accepted"}
	file.seed(t, db, "open", false)
	for _, body := range []string{file.body, "unwanted"} {
		res, err := operator.PutObject(ctx, &s3.PutObjectInput{Bucket: &source, Key: &file.key, Body: strings.NewReader(body)})
		check(t, err)
		if body == file.body {
			db.exec(t, "UPDATE app.attachment_upload SET state='verified',version_id=$1,size=expected_size,sha256=expected_sha256", aws.ToString(res.VersionId))
			db.exec(t, "UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at")
		}
	}
	if err := cluster.Migration(t, "..", "attachments").Run(); err == nil {
		t.Fatal("upgrade discarded references before copy")
	}
	dir := t.TempDir()
	from := cleanupConfig(t, db, bucket).S3
	from.Bucket = source
	check(t, os.WriteFile(from.AccessKeyIDFile, []byte(bucket.Operator.AccessKeyID), 0o600))
	check(t, os.WriteFile(from.SecretAccessKeyFile, []byte(bucket.Operator.SecretAccessKey), 0o600))
	to := cleanupConfig(t, db, bucket).S3
	check(t, os.WriteFile(to.AccessKeyIDFile, []byte(bucket.API.AccessKeyID), 0o600))
	check(t, os.WriteFile(to.SecretAccessKeyFile, []byte(bucket.API.SecretAccessKey), 0o600))
	path := dir + "/transfer.yaml"
	copyFrom := func(src s3store.Config) ([]byte, error) {
		data, err := json.Marshal(map[string]s3store.Config{"Source": src, "Destination": to})
		check(t, err)
		check(t, os.WriteFile(path, data, 0o600))
		cmd := cluster.Migration(t, "..", "attachments")
		cmd.Args = append(cmd.Args, "--copy-objects", path)
		return cmd.CombinedOutput()
	}
	missing := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("<Error><Code>NoSuchVersion</Code><Message>private</Message></Error>"))
	}))
	t.Cleanup(missing.Close)
	src := cleanupHTTPConfig(t, db, missing).S3
	src.Bucket = source
	if out, err := copyFrom(src); err == nil || string(out) != "attachment_copy_failed read: object not found\n" {
		t.Fatalf("missing source version: %v %s", err, out)
	}
	missing.Close()
	if out, err := copyFrom(src); err == nil || string(out) != "attachment_copy_failed read: storage unavailable\n" {
		t.Fatalf("unavailable source: %v %s", err, out)
	}
	wrong := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Amz-Version-Id", "wrong")
		_, _ = w.Write([]byte(file.body))
	}))
	t.Cleanup(wrong.Close)
	src = cleanupHTTPConfig(t, db, wrong).S3
	src.Bucket = source
	if out, err := copyFrom(src); err == nil || string(out) != "attachment_copy_failed source_integrity\n" {
		t.Fatalf("wrong source version: %v %s", err, out)
	}
	file.expect(t, bucket, false)
	for range 2 {
		if out, err := copyFrom(from); err != nil {
			t.Fatalf("copy: %v %s", err, out)
		}
		file.expect(t, bucket, true)
	}
	db.exec(t, "ALTER ROLE attachments_migrator IN DATABASE attachments SET attachments.objects_copied='yes'")
	if out, err := cluster.Migration(t, "..", "attachments").CombinedOutput(); err != nil {
		t.Fatalf("upgrade: %v %s", err, out)
	}
	var confirmed bool
	check(t, db.admin.QueryRow(ctx, "SELECT state='confirmed' AND next_cleanup_at IS NULL AND expected_sha256=sha256($1::bytea) FROM app.attachment_upload WHERE object_key=$2", []byte(file.body), file.key).Scan(&confirmed))
	if !confirmed {
		t.Fatal("confirmation lost")
	}
}
