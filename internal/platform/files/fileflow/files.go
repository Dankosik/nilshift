// Package fileflow implements bounded, integrity-verified HTTP file upload and
// download flows backed by s3store.
package fileflow

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

const (
	binaryContentType        = "application/octet-stream"
	binaryContentDisposition = `attachment; filename="attachment.bin"`
)

var (
	// ErrBindingChanged indicates the authorized object binding changed between pre- and post-storage checks.
	ErrBindingChanged = errors.New("file binding changed")
	// ErrContentMismatch indicates uploaded bytes did not match the expected size or SHA-256 digest.
	ErrContentMismatch = errors.New("file content mismatch")
	// ErrStorage wraps S3 storage or object-metadata failures during upload or download.
	ErrStorage = errors.New("file storage failed")
)

// Limits caps upload and download payload sizes in bytes.
type Limits struct {
	// PutBytes is the maximum upload payload accepted; must be > 0 and <= server.MaxBytes.
	PutBytes int64
	// ReadBytes is the maximum verified download payload; must be >= PutBytes.
	ReadBytes int64
}

// Validate checks that PutBytes is positive and fits within server.MaxBytes,
// ReadBytes is at least PutBytes, and server.TimeoutMillis leaves room beyond
// write.FullReserve for storage I/O plus the binding transaction.
func (l Limits) Validate(server service.Server, write budget.Write) error {
	if l.PutBytes <= 0 || l.PutBytes > server.MaxBytes || l.ReadBytes < l.PutBytes {
		return s3store.ErrConfig.Field("StorageLimits", configerr.Conflict)
	}
	if err := write.ValidateTimeout(server.TimeoutMillis); err != nil {
		return err
	}
	if time.Duration(server.TimeoutMillis)*time.Millisecond <= write.FullReserve() {
		return budget.ErrTimeoutConflict
	}
	return nil
}

// Files coordinates bounded S3 uploads and double-checked authorized downloads.
// Files is safe for concurrent use after Attach; a nil or zero Files fails
// closed with configerr.ErrAssembly.
type Files struct {
	store       *s3store.Store
	limits      Limits
	bindReserve time.Duration
}

// Attach validates limits against server and write budgets, opens an S3 store,
// registers idle-connection cleanup on scope, and returns Files.
func Attach(scope *proc.Scope, cfg s3store.Config, server service.Server, write budget.Write, limits Limits) (*Files, error) {
	if err := limits.Validate(server, write); err != nil {
		return nil, err
	}
	store, err := s3store.New(cfg)
	if err != nil {
		return nil, err
	}
	if err := scope.OwnClose(store.CloseIdleConnections); err != nil {
		return nil, err
	}
	return &Files{
		store:       store,
		limits:      limits,
		bindReserve: write.FullReserve(),
	}, nil
}

func (f *Files) ready() bool {
	return f != nil && f.store != nil
}

// ReadAuthorized resolves the object via visible, reads and verifies its bytes
// from S3 within ReadBytes, and re-invokes visible afterwards so concurrent
// revocation or rebinding fails with ErrBindingChanged.
func (f *Files) ReadAuthorized(ctx context.Context, visible func(context.Context) (s3store.Object, error)) ([]byte, error) {
	if !f.ready() || visible == nil {
		return nil, configerr.ErrAssembly
	}
	original, err := visible(ctx)
	if err != nil {
		return nil, err
	}
	data, err := f.store.ReadVerified(ctx, original, f.limits.ReadBytes)
	if err != nil {
		return nil, errors.Join(ErrStorage, err)
	}
	current, err := visible(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if current != original {
		return nil, ErrBindingChanged
	}
	return data, nil
}

// Download serves an authorized binary download with no-store, nosniff, and
// attachment headers (omitting the body on HEAD), delegating errors to problem.
func (f *Files) Download(
	w http.ResponseWriter,
	r *http.Request,
	visible func(context.Context) (s3store.Object, error),
	problem func(context.Context, http.ResponseWriter, error),
) {
	if problem == nil {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	ctx := r.Context()
	data, err := f.ReadAuthorized(ctx, visible)
	if err != nil {
		problem(ctx, w, err)
		return
	}
	header := w.Header()
	header.Set("Content-Type", binaryContentType)
	header.Set("Content-Length", strconv.Itoa(len(data)))
	header.Set("Content-Disposition", binaryContentDisposition)
	header.Set("Cache-Control", "no-store")
	header.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}
