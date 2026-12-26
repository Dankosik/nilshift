package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrInvalid     = errors.New("invalid object or size limit")
	ErrUnavailable = errors.New("storage unavailable")
	ErrIntegrity   = errors.New("object integrity failure")
	ErrNotFound    = errors.New("version not found")
)

type ObjectVersion struct {
	Key       string
	VersionID string
	Size      int64
	SHA256    [sha256.Size]byte
}

func (ObjectVersion) String() string       { return "[redacted]" }
func (ObjectVersion) GoString() string     { return "s3store.ObjectVersion{[redacted]}" }
func (ObjectVersion) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (s *Store) CheckVersioning(ctx context.Context) error {
	if s == nil || s.sdk == nil {
		return ErrConfig
	}
	out, err := s.sdk.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: &s.bucket})
	if err != nil {
		return fmt.Errorf("s3 versioning: %w", classify(ctx, err))
	}
	if out.Status != types.BucketVersioningStatusEnabled {
		return fmt.Errorf("s3 versioning disabled: %w", ErrUnavailable)
	}
	return nil
}

func validKey(key string) bool {
	return strict.CleanBounded(key, 1024) && fs.ValidPath(key) && key != "."
}

func ValidVersionID(id string) bool {
	return strict.CleanBounded(id, 1024) && id != "null"
}

func (s *Store) PutVerified(ctx context.Context, key string, body []byte) (ObjectVersion, error) {
	if s == nil || s.sdk == nil {
		return ObjectVersion{}, ErrConfig
	}
	if !validKey(key) {
		return ObjectVersion{}, fmt.Errorf("s3 put: %w", ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return ObjectVersion{}, fmt.Errorf("s3 put: %w", err)
	}
	obj := ObjectVersion{Key: key, Size: int64(len(body)), SHA256: sha256.Sum256(body)}
	out, err := s.sdk.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: &key, ContentLength: &obj.Size, Body: bytes.NewReader(bytes.Clone(body)),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(obj.SHA256[:])),
	})
	if err != nil {
		return ObjectVersion{}, fmt.Errorf("s3 put: %w", classify(ctx, err))
	}
	obj.VersionID = aws.ToString(out.VersionId)
	if !ValidVersionID(obj.VersionID) {
		return ObjectVersion{}, fmt.Errorf("s3 put: %w", ErrIntegrity)
	}
	if _, err := s.readAndVerifyVersion(ctx, obj); err != nil {
		return ObjectVersion{}, fmt.Errorf("s3 put verification: %w", err)
	}
	return obj, nil
}

func (s *Store) ReadVerified(ctx context.Context, obj ObjectVersion, maxBytes int64) ([]byte, error) {
	if s == nil || s.sdk == nil {
		return nil, ErrConfig
	}
	if !validKey(obj.Key) || !ValidVersionID(obj.VersionID) || maxBytes <= 0 || obj.Size < 0 || obj.Size > maxBytes || obj.Size >= math.MaxInt {
		return nil, fmt.Errorf("s3 read: %w", ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	body, err := s.readAndVerifyVersion(ctx, obj)
	if err != nil {
		return nil, fmt.Errorf("s3 read: %w", err)
	}
	return body, nil
}

func (s *Store) readAndVerifyVersion(ctx context.Context, obj ObjectVersion) ([]byte, error) {
	out, err := s.sdk.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &obj.Key, VersionId: &obj.VersionID})
	if err != nil {
		return nil, classify(ctx, err)
	}
	defer func() { _ = out.Body.Close() }()
	if aws.ToString(out.VersionId) != obj.VersionID || (out.ContentLength != nil && *out.ContentLength != obj.Size) {
		return nil, ErrIntegrity
	}
	body, err := io.ReadAll(io.LimitReader(out.Body, obj.Size+1))
	if err != nil {
		return nil, classify(ctx, err)
	}
	if int64(len(body)) != obj.Size || sha256.Sum256(body) != obj.SHA256 {
		return nil, ErrIntegrity
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return body, nil
}

func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "NoSuchKey", "NoSuchVersion":
			return ErrNotFound
		case "BadDigest":
			return ErrIntegrity
		}
	}
	return ErrUnavailable
}
