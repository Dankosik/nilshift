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

const maxKeyBytes = 1024

var (
	// ErrInvalid indicates an invalid object key, version ID, size, or read bound.
	ErrInvalid = errors.New("invalid object or size limit")
	// ErrUnavailable indicates an unclassified or transient S3 transport/API failure.
	ErrUnavailable = errors.New("storage unavailable")
	// ErrIntegrity indicates unexpected bucket versioning, size mismatch, or SHA-256 mismatch.
	ErrIntegrity = errors.New("object integrity failure")
	// ErrNotFound indicates the requested object key or version does not exist.
	ErrNotFound = errors.New("object not found")
)

// Object identifies an immutable S3 object by key, exact byte size, and SHA-256
// digest. Its formatted and logged representations are redacted.
type Object struct {
	Key    string
	Size   int64
	SHA256 [sha256.Size]byte
}

// String redacts Object when formatted.
func (Object) String() string { return "[redacted]" }

// GoString redacts Object in %#v formatting.
func (Object) GoString() string { return "s3store.Object{[redacted]}" }

// LogValue redacts Object in structured logs.
func (Object) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// MatchesContent reports whether body has the exact Size and SHA256 digest of o.
func (o Object) MatchesContent(body []byte) bool {
	return int64(len(body)) == o.Size && sha256.Sum256(body) == o.SHA256
}

// ValidKey reports whether key is a clean, non-root fs.ValidPath within 1024 bytes.
func ValidKey(key string) bool {
	return strict.CleanBounded(key, maxKeyBytes) && fs.ValidPath(key) && key != "."
}

// PutVerified uploads a defensive copy of body under key using If-None-Match:*
// and a SHA-256 checksum, leaving callers free to reuse body after return. If
// the object already exists (PreconditionFailed), it reads back and verifies
// identical content before succeeding. Unopened stores return ErrConfig,
// invalid keys return ErrInvalid, and versioned or mismatched responses fail
// with ErrIntegrity.
func (s *Store) PutVerified(ctx context.Context, key string, body []byte) (Object, error) {
	if !s.ready() {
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

	payload := bytes.Clone(body)
	obj := Object{
		Key:    key,
		Size:   int64(len(payload)),
		SHA256: sha256.Sum256(payload),
	}
	digest := base64.StdEncoding.EncodeToString(obj.SHA256[:])

	out, err := s.sdk.PutObject(ctx, &s3.PutObjectInput{
		Bucket:         &s.bucket,
		Key:            &key,
		IfNoneMatch:    aws.String("*"),
		ContentLength:  &obj.Size,
		ChecksumSHA256: &digest,
		Body:           bytes.NewReader(payload),
	})
	if err == nil {
		if err := verifyPutOutput(out, digest); err != nil {
			return Object{}, fmt.Errorf("s3 put: %w", err)
		}
		return obj, nil
	}
	if !isAPIErrorCode(err, "PreconditionFailed") {
		return Object{}, fmt.Errorf("s3 put: %w", Classify(ctx, err))
	}
	if _, err := s.readAndVerify(ctx, obj, nil); err != nil {
		return Object{}, fmt.Errorf("s3 put verification: %w", err)
	}
	return obj, nil
}

func verifyPutOutput(out *s3.PutObjectOutput, expectedDigest string) error {
	wrongChecksum := out.ChecksumSHA256 != nil && *out.ChecksumSHA256 != expectedDigest
	if aws.ToString(out.VersionId) != "" || wrongChecksum {
		return ErrIntegrity
	}
	return nil
}

func isAPIErrorCode(err error, code string) bool {
	api, ok := errors.AsType[smithy.APIError](err)
	return ok && api.ErrorCode() == code
}

// ReadVerified downloads the unversioned object described by obj within
// maxBytes and verifies exact size, unversioned response, and SHA-256 digest.
// Unopened stores return ErrConfig; invalid references return ErrInvalid.
func (s *Store) ReadVerified(ctx context.Context, obj Object, maxBytes int64) ([]byte, error) {
	body, err := s.read(ctx, obj, nil, maxBytes)
	if err != nil && !errors.Is(err, ErrConfig) {
		return nil, fmt.Errorf("s3 read: %w", err)
	}
	return body, err
}

// ReadVersionVerified downloads the specific versionID of obj within maxBytes
// and verifies the returned version ID, exact size, and SHA-256 digest.
// Unopened stores return ErrConfig; invalid references or version IDs return
// ErrInvalid.
func (s *Store) ReadVersionVerified(ctx context.Context, obj Object, versionID string, maxBytes int64) ([]byte, error) {
	return s.read(ctx, obj, &versionID, maxBytes)
}

func (s *Store) read(ctx context.Context, obj Object, versionID *string, maxBytes int64) ([]byte, error) {
	if !s.ready() {
		return nil, ErrConfig
	}
	if err := validateReadRequest(obj, versionID, maxBytes); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.readAndVerify(ctx, obj, versionID)
}

func validateReadRequest(obj Object, versionID *string, maxBytes int64) error {
	if !ValidKey(obj.Key) || maxBytes <= 0 || obj.Size < 0 || obj.Size > maxBytes || obj.Size >= math.MaxInt {
		return ErrInvalid
	}
	if versionID != nil && !validVersionID(*versionID) {
		return ErrInvalid
	}
	return nil
}

func validVersionID(versionID string) bool {
	return strict.CleanBounded(versionID, maxKeyBytes) && versionID != "null"
}

func (s *Store) readAndVerify(ctx context.Context, obj Object, versionID *string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := s.sdk.GetObject(ctx, &s3.GetObjectInput{
		Bucket:    &s.bucket,
		Key:       &obj.Key,
		VersionId: versionID,
	})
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

// Delete removes key from the configured bucket. It fails with ErrIntegrity if
// the bucket produces a delete marker or version ID.
func (s *Store) Delete(ctx context.Context, key string) error {
	if !s.ready() {
		return ErrConfig
	}
	if !ValidKey(key) {
		return fmt.Errorf("s3 delete: %w", ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("s3 delete: %w", err)
	}
	out, err := s.sdk.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &s.bucket,
		Key:    &key,
	})
	if err != nil {
		return fmt.Errorf("s3 delete: %w", Classify(ctx, err))
	}
	if aws.ToBool(out.DeleteMarker) || aws.ToString(out.VersionId) != "" {
		return fmt.Errorf("s3 delete: %w", ErrIntegrity)
	}
	return nil
}

// Classify maps S3 SDK and context errors to context errors, fs.ErrPermission
// (HTTP 403), ErrNotFound, ErrIntegrity (BadDigest), or ErrUnavailable. A nil
// ctx skips context inspection without panicking.
func Classify(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil {
		if cause := ctx.Err(); cause != nil {
			return cause
		}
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
