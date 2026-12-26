//go:build integration

package seaweed_test

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"example.com/backend/tests/fixtures/seaweed"
)

func TestStorage(t *testing.T) {
	s := seaweed.Start(t)
	api := s.Client(s.API)
	cfg, err := api.GetBucketVersioning(t.Context(), &s3.GetBucketVersioningInput{Bucket: aws.String(seaweed.Bucket)})
	check(t, err)
	if cfg.Status != types.BucketVersioningStatusEnabled {
		t.Fatal("versioning not enabled")
	}

	prefix := "attachments/" + rand.Text() + "/"
	key := prefix + rand.Text()
	first, second := rand.Text(), rand.Text()+"-second"
	accepted := put(t, api, key, first)
	extra := put(t, api, key, second)
	if accepted == extra {
		t.Fatal("PUT reused a version")
	}
	read(t, api, key, accepted, first)
	read(t, api, key, extra, second)
	worker := s.Client(s.Worker)
	neighbor, other := key+"-neighbor", rand.Text()
	adjacent := put(t, api, neighbor, other)
	t.Run("roles", func(t *testing.T) {
		head, err := worker.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: &key, VersionId: &accepted,
		})
		check(t, err)
		if aws.ToString(head.VersionId) != accepted {
			t.Fatal("HEAD did not identify accepted version")
		}
		options := api.Options()
		options.Credentials = aws.AnonymousCredentials{}
		anonymous, err := s3.New(options).GetObject(t.Context(), &s3.GetObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: &key, VersionId: &accepted,
		})
		if err == nil {
			check(t, anonymous.Body.Close())
		}
		wantError(t, err, "AccessDenied")
		_, err = worker.DeleteObject(t.Context(), &s3.DeleteObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: &key,
		})
		wantError(t, err, "AccessDenied")
		_, err = api.DeleteObject(t.Context(), &s3.DeleteObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: &key, VersionId: &accepted,
		})
		wantError(t, err, "AccessDenied")
		_, err = api.ListObjectVersions(t.Context(), &s3.ListObjectVersionsInput{Bucket: aws.String(seaweed.Bucket)})
		wantError(t, err, "AccessDenied")
		_, err = worker.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: &key, Body: strings.NewReader(first),
		})
		wantError(t, err, "AccessDenied")
		_, err = api.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: aws.String("outside"), Body: strings.NewReader(first),
		})
		wantError(t, err, "AccessDenied")
		for _, client := range []*s3.Client{api, worker} {
			_, err = client.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{
				Bucket: aws.String(seaweed.Bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusSuspended},
			})
			wantError(t, err, "AccessDenied")
		}
	})
	t.Run("pagination-and-delete", func(t *testing.T) {
		list(t, worker, prefix, map[string]string{accepted: key, extra: key, adjacent: neighbor})
		for range 2 {
			_, err := worker.DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(seaweed.Bucket), Key: &key, VersionId: &extra,
			})
			check(t, err)
		}
		list(t, worker, prefix, map[string]string{accepted: key, adjacent: neighbor})
		read(t, api, key, accepted, first)
		read(t, api, neighbor, adjacent, other)
	})
	t.Run("checksum", func(t *testing.T) {
		_, err := api.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(seaweed.Bucket), Key: &key, Body: strings.NewReader(second),
			ContentLength: aws.Int64(int64(len(second))), ChecksumSHA256: aws.String(checksum(first)),
		})
		wantError(t, err, "BadDigest")
	})
	t.Run("unversioned", func(t *testing.T) {
		operator := s.Client(s.Operator)
		bucket := "unversioned"
		_, err := operator.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: &bucket})
		check(t, err)
		res, err := operator.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: &bucket, Key: &key, Body: strings.NewReader(first), ChecksumSHA256: aws.String(checksum(first)),
		})
		check(t, err)
		if aws.ToString(res.VersionId) != "" {
			t.Fatal("unversioned bucket returned a version")
		}
	})
	t.Run("logs", func(t *testing.T) {
		logs := s.Logs(t)
		values := []string{prefix, key, accepted, extra, adjacent, neighbor, s.Endpoint}
		for _, body := range []string{first, second, other} {
			sum := sha256.Sum256([]byte(body))
			values = append(values, body, checksum(body), hex.EncodeToString(sum[:]))
		}
		for _, cred := range []aws.Credentials{s.Operator, s.API, s.Worker} {
			values = append(values, cred.AccessKeyID, cred.SecretAccessKey)
		}
		for i, value := range values {
			if strings.Contains(logs, value) || strings.Contains(logs, url.QueryEscape(value)) {
				t.Errorf("server logs include canary %d", i)
			}
		}
	})
}

func wantError(t *testing.T, err error, code string) {
	t.Helper()
	api, ok := errors.AsType[smithy.APIError](err)
	if !ok {
		t.Fatalf("want %s, got %T", code, err)
	}
	if api.ErrorCode() != code {
		t.Fatalf("want %s, got %s", code, api.ErrorCode())
	}
}

func list(t *testing.T, client *s3.Client, prefix string, want map[string]string) {
	t.Helper()
	input := &s3.ListObjectVersionsInput{
		Bucket: aws.String(seaweed.Bucket), Prefix: &prefix, MaxKeys: aws.Int32(1),
	}
	for {
		page, err := client.ListObjectVersions(t.Context(), input)
		check(t, err)
		if len(page.Versions) != 1 || len(page.DeleteMarkers) != 0 {
			t.Fatal("expected one object version per page")
		}
		v := page.Versions[0]
		version := aws.ToString(v.VersionId)
		if want[version] == "" || want[version] != aws.ToString(v.Key) {
			t.Fatal("unexpected or repeated version")
		}
		delete(want, version)
		if !aws.ToBool(page.IsTruncated) {
			break
		}
		if aws.ToString(page.NextKeyMarker) != aws.ToString(v.Key) || aws.ToString(page.NextVersionIdMarker) != version {
			t.Fatal("unexpected continuation markers")
		}
		input.KeyMarker, input.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
	}
	if len(want) != 0 {
		t.Fatal("missing object versions")
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		if api, ok := errors.AsType[smithy.APIError](err); ok {
			t.Fatalf("unexpected S3 error: %s", api.ErrorCode())
		}
		t.Fatalf("unexpected failure: %T", err)
	}
}

func checksum(body string) string {
	sum := sha256.Sum256([]byte(body))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func put(t *testing.T, client *s3.Client, key, body string) string {
	t.Helper()
	res, err := client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &key, Body: strings.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))), ChecksumSHA256: aws.String(checksum(body)),
	})
	check(t, err)
	version := aws.ToString(res.VersionId)
	if version == "" || version == "null" {
		t.Fatal("PUT omitted a concrete version")
	}
	return version
}

func read(t *testing.T, client *s3.Client, key, version, want string) {
	t.Helper()
	res, err := client.GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &key, VersionId: &version,
	})
	check(t, err)
	body, err := io.ReadAll(res.Body)
	check(t, res.Body.Close())
	check(t, err)
	if aws.ToString(res.VersionId) != version || aws.ToInt64(res.ContentLength) != int64(len(want)) || string(body) != want {
		t.Fatal("GET returned a different version, length or content")
	}
}
