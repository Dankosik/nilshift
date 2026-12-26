package s3store_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestNativeClientExample(t *testing.T) {
	cfg := config(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("versionId") != "snapshot" {
			http.Error(w, "private error", http.StatusForbidden)
			return
		}
		_, _ = io.WriteString(w, "backup")
	})
	store := openStore(t, cfg)

	unavailable := errors.New("snapshot unavailable")
	export := func(ctx context.Context, version string, dst io.Writer) error {
		out, err := store.Client().GetObject(ctx, &s3.GetObjectInput{
			Bucket: &cfg.Bucket, Key: aws.String("backups/latest"), VersionId: &version,
		})
		if err != nil {
			return unavailable
		}
		defer out.Body.Close()
		if _, err := io.Copy(dst, out.Body); err != nil {
			return errors.New("snapshot transfer incomplete")
		}
		return nil
	}
	var dst strings.Builder
	if err := export(t.Context(), "snapshot", &dst); err != nil || dst.String() != "backup" {
		t.Fatal("snapshot not exported")
	}
	if err := export(t.Context(), "missing", io.Discard); !errors.Is(err, unavailable) {
		t.Fatal("expected safe export failure")
	}
}
