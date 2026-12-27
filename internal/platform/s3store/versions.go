package s3store

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"example.com/backend/internal/platform/service/strict"
)

type Version struct {
	Key, VersionID string `json:"-"`
}

func (Version) String() string       { return "[redacted]" }
func (Version) GoString() string     { return "s3store.Version{[redacted]}" }
func (Version) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type VersionPage struct {
	Version            Version
	DeleteMarker, More bool
}

func ValidPrefix(prefix string) bool {
	key, ok := strings.CutSuffix(prefix, "/")
	return ok && len(prefix) < 1024 && validKey(key)
}

func (s *Store) ListVersion(ctx context.Context, prefix string, after Version) (VersionPage, bool, error) {
	if s == nil || s.sdk == nil {
		return VersionPage{}, false, ErrConfig
	}
	if !ValidPrefix(prefix) {
		return VersionPage{}, false, ErrInvalid
	}
	input := &s3.ListObjectVersionsInput{Bucket: &s.bucket, Prefix: &prefix, MaxKeys: aws.Int32(1)}
	if after != (Version{}) {
		if !after.validMarker(prefix) {
			return VersionPage{}, false, ErrInvalid
		}
		input.KeyMarker, input.VersionIdMarker = &after.Key, &after.VersionID
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.sdk.ListObjectVersions(ctx, input)
	if err != nil {
		return VersionPage{}, false, versionError(err)
	}
	return parseVersionPage(out, prefix, after)
}

func parseVersionPage(out *s3.ListObjectVersionsOutput, prefix string, after Version) (VersionPage, bool, error) {
	if out.IsTruncated == nil || len(out.Versions)+len(out.DeleteMarkers) > 1 || len(out.CommonPrefixes) > 0 {
		return VersionPage{}, false, ErrIntegrity
	}
	page := VersionPage{More: *out.IsTruncated}
	next := Version{Key: aws.ToString(out.NextKeyMarker), VersionID: aws.ToString(out.NextVersionIdMarker)}
	switch {
	case len(out.DeleteMarkers) > 0:
		v := out.DeleteMarkers[0]
		page.Version = Version{Key: aws.ToString(v.Key), VersionID: aws.ToString(v.VersionId)}
		page.DeleteMarker = true
	case len(out.Versions) > 0:
		v := out.Versions[0]
		page.Version = Version{Key: aws.ToString(v.Key), VersionID: aws.ToString(v.VersionId)}
	default:
		if page.More || next != (Version{}) {
			return VersionPage{}, false, ErrIntegrity
		}
		return page, false, nil
	}
	v := page.Version
	if !v.validMarker(prefix) || v.Key < after.Key || v == after {
		return VersionPage{}, false, ErrIntegrity
	}
	if next != v && (page.More || next != (Version{})) {
		return VersionPage{}, false, ErrIntegrity
	}
	return page, true, nil
}

func (v Version) validMarker(prefix string) bool {
	return strings.HasPrefix(v.Key, prefix) && strict.CleanBounded(v.Key, 1024) && strict.CleanBounded(v.VersionID, 1024)
}

func (v Version) Valid() bool { return validKey(v.Key) && ValidVersionID(v.VersionID) }

func (s *Store) HasVersion(ctx context.Context, v Version) (bool, error) {
	if s == nil || s.sdk == nil {
		return false, ErrConfig
	}
	if !v.Valid() {
		return false, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.sdk.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &v.Key, VersionId: &v.VersionID})
	if err != nil {
		if status, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && status.HTTPStatusCode() == http.StatusNotFound {
			return false, nil
		}
		return false, versionError(err)
	}
	return !aws.ToBool(out.DeleteMarker) && aws.ToString(out.VersionId) == v.VersionID, nil
}

func (s *Store) DeleteVersion(ctx context.Context, v Version) error {
	if s == nil || s.sdk == nil {
		return ErrConfig
	}
	if !v.Valid() {
		return ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	out, err := s.sdk.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &v.Key, VersionId: &v.VersionID})
	if err != nil {
		return versionError(err)
	}
	if aws.ToBool(out.DeleteMarker) || out.VersionId != nil && *out.VersionId != v.VersionID {
		return ErrIntegrity
	}
	return nil
}

func versionError(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ErrUnavailable
}
