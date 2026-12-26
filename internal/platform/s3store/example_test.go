package s3store_test

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"example.com/backend/internal/platform/s3store"
)

func ExampleStore_Client() {
	cfg := s3store.Config{
		Endpoint: "https://storage.example.org", Region: "us-east-1", Bucket: "private-bucket",
		CAFile: "/run/secrets/ca.pem", AccessKeyIDFile: "/run/secrets/access", SecretAccessKeyFile: "/run/secrets/secret",
		RequestTimeoutMillis: 5000,
	}
	store, err := s3store.New(cfg)
	if err != nil {
		slog.Error("storage configuration rejected", "error", err)
		return
	}
	defer store.CloseIdleConnections()

	export := func(ctx context.Context, dst io.Writer) error {
		out, err := store.Client().GetObject(ctx, &s3.GetObjectInput{
			Bucket: &cfg.Bucket, Key: aws.String("backups/snapshot"), VersionId: aws.String("version"),
		})
		if err != nil {
			return errors.New("snapshot unavailable")
		}
		defer out.Body.Close()
		if _, err := io.Copy(dst, out.Body); err != nil {
			return errors.New("snapshot transfer incomplete")
		}
		return nil
	}
	if err := export(context.Background(), io.Discard); err != nil {
		slog.Error("export failed", "error", err)
	}
}
