//go:build integration

package integration_test

import (
	"crypto/rand"
	"encoding/json/v2"
	"io/fs"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments"
)

func TestUpgradeObjects(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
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
	old.Checks = append([]migrate.Check{{Name: "legacy.cleanup", SQL: "SELECT has_table_privilege('attachments_worker','app.river_job','DELETE')"}}, old.Checks[1:]...)
	old.Config = cluster.Config("attachments_migrator")
	_, err := migrate.Run(ctx, old)
	check(t, err)
	bucket := seaweed.Start(t)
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
	data, err := json.Marshal(map[string]s3store.Config{"Source": from, "Destination": to})
	check(t, err)
	path := dir + "/transfer.yaml"
	check(t, os.WriteFile(path, data, 0o600))
	for range 2 {
		cmd := cluster.Migration(t, "..", "attachments")
		cmd.Args = append(cmd.Args, "--copy-objects", path)
		if out, err := cmd.CombinedOutput(); err != nil {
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
