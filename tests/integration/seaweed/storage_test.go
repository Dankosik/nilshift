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
	"github.com/aws/smithy-go"

	"example.com/backend/tests/fixtures/seaweed"
)

func TestStorage(t *testing.T) {
	s := seaweed.Start(t)
	t.Run("raw_s3", func(t *testing.T) {
		ctx := t.Context()
		api, worker := s.Client(s.API), s.Client(s.Worker)
		key := "attachments/" + rand.Text()
		bucket := seaweed.Bucket
		first, second := rand.Text(), rand.Text()+"-second"
		put := func(client *s3.Client, k, body, digest string) error {
			_, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: &bucket, Key: &k, Body: strings.NewReader(body),
				ChecksumSHA256: &digest, IfNoneMatch: aws.String("*"),
			})
			return err
		}
		type result struct {
			body string
			err  error
		}
		done := make(chan result, 2)
		start := make(chan struct{})
		for _, body := range []string{first, second} {
			client := s.Client(s.API)
			go func() {
				<-start
				done <- result{body, put(client, key, body, checksum(body))}
			}()
		}
		close(start)
		a, b := <-done, <-done
		if a.err != nil {
			a, b = b, a
		}
		check(t, a.err)
		if e, ok := errors.AsType[smithy.APIError](b.err); !ok || (e.ErrorCode() != "PreconditionFailed" && e.ErrorCode() != "ConditionalRequestConflict") {
			t.Fatalf("concurrent write did not conflict: %T", b.err)
		}
		wantError(t, put(api, key, b.body, checksum(b.body)), "PreconditionFailed")
		input := &s3.GetObjectInput{Bucket: &bucket, Key: &key}
		read := func() string {
			res, err := api.GetObject(ctx, input)
			check(t, err)
			body, err := io.ReadAll(res.Body)
			check(t, res.Body.Close())
			check(t, err)
			return string(body)
		}
		if read() != a.body {
			t.Fatal("conditional PUT replaced winner")
		}
		wantError(t, put(api, key+"-bad", second, checksum(first)), "BadDigest")
		wantError(t, put(api, "outside", first, checksum(first)), "AccessDenied")
		wantError(t, put(worker, key+"-worker", first, checksum(first)), "AccessDenied")
		_, err := worker.GetObject(ctx, input)
		wantError(t, err, "AccessDenied")
		options := api.Options()
		options.Credentials = aws.AnonymousCredentials{}
		_, err = s3.New(options).GetObject(ctx, input)
		wantError(t, err, "AccessDenied")
		del := &s3.DeleteObjectInput{Bucket: &bucket, Key: &key}
		_, err = api.DeleteObject(ctx, del)
		wantError(t, err, "AccessDenied")
		for _, client := range []*s3.Client{api, worker} {
			_, err = client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket})
			wantError(t, err, "AccessDenied")
		}
		for range 2 {
			_, err = worker.DeleteObject(ctx, del)
			check(t, err)
		}
		_, err = api.GetObject(ctx, input)
		wantError(t, err, "NoSuchKey")
		check(t, put(api, key, b.body, checksum(b.body)))
		if read() != b.body {
			t.Fatal("late creation failed")
		}
		t.Run("logs", func(t *testing.T) {
			logs := s.Logs(t)
			values := []string{key, s.Endpoint}
			for _, body := range []string{first, second} {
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
	})
	t.Run("s3store", func(t *testing.T) { testStore(t, s) })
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
