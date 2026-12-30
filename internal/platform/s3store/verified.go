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
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrInvalid     = errors.New("invalid object or size limit")
	ErrUnavailable = errors.New("storage unavailable")
	ErrIntegrity   = errors.New("object integrity failure")
	ErrNotFound    = errors.New("object not found")
)

type Object struct {
	Key    string
	Size   int64
	SHA256 [sha256.Size]byte
}

func (Object) String() string       { return "[redacted]" }
func (Object) GoString() string     { return "s3store.Object{[redacted]}" }
func (Object) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (o Object) MatchesContent(body []byte) bool {
	return int64(len(body)) == o.Size && sha256.Sum256(body) == o.SHA256
}

func ValidKey(key string) bool {
	return strict.CleanBounded(key, 1024) && fs.ValidPath(key) && key != "."
}

func (s *Store) PutVerified(ctx context.Context, key string, body []byte) (Object, error) {
	if s == nil || s.sdk == nil {
		return Object{}, ErrConfig
	}
	if !ValidKey(key) {
		return Object{}, fmt.Errorf("s3 put: %w", ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return Object{}, fmt.Errorf("s3 put: %w", err)
	}
	obj := Object{Key: key, Size: int64(len(body)), SHA256: sha256.Sum256(body)}
	digest := base64.StdEncoding.EncodeToString(obj.SHA256[:])
	out, err := s.sdk.PutObject(ctx, &s3.PutObjectInput{
		Bucket:         &s.bucket,
		Key:            &key,
		IfNoneMatch:    aws.String("*"),
		ContentLength:  &obj.Size,
		ChecksumSHA256: &digest,
		Body:           bytes.NewReader(bytes.Clone(body)),
	})
	if err == nil {
		wrongChecksum := out.ChecksumSHA256 != nil && *out.ChecksumSHA256 != digest
		if aws.ToString(out.VersionId) != "" || wrongChecksum {
			return Object{}, fmt.Errorf("s3 put: %w", ErrIntegrity)
		}
		return obj, nil
	}

	api, ok := errors.AsType[smithy.APIError](err)
	if !ok || api.ErrorCode() != "PreconditionFailed" {
		return Object{}, fmt.Errorf("s3 put: %w", Classify(ctx, err))
	}
	if _, err := s.readAndVerify(ctx, obj, nil); err != nil {
		return Object{}, fmt.Errorf("s3 put verification: %w", err)
	}
	return obj, nil
}

func (s *Store) ReadVerified(ctx context.Context, obj Object, maxBytes int64) ([]byte, error) {
	body, err := s.read(ctx, obj, nil, maxBytes)
	if err != nil && !errors.Is(err, ErrConfig) {
		return nil, fmt.Errorf("s3 read: %w", err)
	}
	return body, err
}

func (s *Store) ReadVersionVerified(ctx context.Context, obj Object, versionID string, maxBytes int64) ([]byte, error) {
	return s.read(ctx, obj, &versionID, maxBytes)
}

func (s *Store) read(ctx context.Context, obj Object, versionID *string, maxBytes int64) ([]byte, error) {
	if s == nil || s.sdk == nil {
		return nil, ErrConfig
	}
	if !ValidKey(obj.Key) || maxBytes <= 0 || obj.Size < 0 || obj.Size > maxBytes || obj.Size >= math.MaxInt {
		return nil, ErrInvalid
	}
	if versionID != nil && (*versionID == "" || *versionID == "null") {
		return nil, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.readAndVerify(ctx, obj, versionID)
}

func (s *Store) readAndVerify(ctx context.Context, obj Object, versionID *string) ([]byte, error) {
	out, err := s.sdk.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &obj.Key, VersionId: versionID})
	if err != nil {
		return nil, Classify(ctx, err)
	}
	defer func() { _ = out.Body.Close() }()
	wrongLength := out.ContentLength != nil && *out.ContentLength != obj.Size
	if aws.ToString(out.VersionId) != aws.ToString(versionID) || wrongLength {
		return nil, ErrIntegrity
	}
	body, err := io.ReadAll(io.LimitReader(out.Body, obj.Size+1))
	if err != nil {
		return nil, Classify(ctx, err)
	}
	if !obj.MatchesContent(body) {
		return nil, ErrIntegrity
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return body, nil
}

func (s *Store) Delete(ctx context.Context, key string) error {
	if s == nil || s.sdk == nil {
		return ErrConfig
	}
	if !ValidKey(key) {
		return ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	out, err := s.sdk.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return fmt.Errorf("s3 delete: %w", Classify(ctx, err))
	}
	if aws.ToBool(out.DeleteMarker) || aws.ToString(out.VersionId) != "" {
		return ErrIntegrity
	}
	return nil
}

func Classify(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if response, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && response.HTTPStatusCode() == http.StatusForbidden {
		return fs.ErrPermission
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
