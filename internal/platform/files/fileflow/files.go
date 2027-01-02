// Package fileflow implements bounded, integrity-verified HTTP file upload and
// download flows backed by s3store.
package fileflow

import (
	"context"
	"errors"
	"log/slog"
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

// Files coordinates bounded S3 uploads and double-checked authorized downloads.
type Files struct {
	store       *s3store.Store
	limits      Limits
	bindReserve time.Duration
}

// Validate checks that PutBytes and ReadBytes fit within server.MaxBytes and
// that server.TimeoutMillis leaves room beyond write.FullReserve for storage
// I/O plus the binding transaction.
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

// ReadAuthorized resolves the object via visible, reads and verifies its bytes
// from S3 within ReadBytes, and re-invokes visible afterwards so concurrent
// revocation or rebinding fails with ErrBindingChanged.
func (f *Files) ReadAuthorized(ctx context.Context, visible func(context.Context) (s3store.Object, error)) ([]byte, error) {
	if f == nil || f.store == nil || visible == nil {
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
func (f *Files) Download(w http.ResponseWriter, r *http.Request,
	visible func(context.Context) (s3store.Object, error),
	problem func(context.Context, http.ResponseWriter, error),
) {
	if problem == nil {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	data, err := f.ReadAuthorized(r.Context(), visible)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	header := w.Header()
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Content-Length", strconv.Itoa(len(data)))
	header.Set("Content-Disposition", `attachment; filename="attachment.bin"`)
	header.Set("Cache-Control", "no-store")
	header.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

// Target describes the reserved S3 object metadata and whether its upload was
// already accepted before this request.
type Target struct {
	s3store.Object
	AlreadyAccepted bool
}

// Observation records the pre-upload Target and whether uploaded bytes matched
// its expected size and SHA-256 digest. Its formatted and logged forms are
// redacted.
type Observation struct {
	target  Target
	matches bool
}

// String redacts Observation when formatted.
func (Observation) String() string { return "[redacted]" }

// GoString redacts Observation in %#v formatting.
func (Observation) GoString() string { return "fileflow.Observation{[redacted]}" }

// LogValue redacts Observation in structured logs.
func (Observation) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// ShouldBind compares the pre-upload target with current state inside the
// caller's binding transaction. It returns ErrBindingChanged if the object
// binding changed or lost acceptance, and true only when uploaded bytes
// matched and the target is not yet accepted.
func (o Observation) ShouldBind(current Target) (bool, error) {
	lostAcceptance := o.target.AlreadyAccepted && !current.AlreadyAccepted
	if o.target.Key == "" || current.Object != o.target.Object || lostAcceptance {
		return false, ErrBindingChanged
	}
	return o.matches && !current.AlreadyAccepted, nil
}

// Handler handles an authenticated HTTP file request for actor A and resource id.
type Handler[A any] func(http.ResponseWriter, *http.Request, A, string)

// Upload returns a Handler that loads the Target, reads at most
// min(target.Size, PutBytes) bytes, writes verified bytes to S3 when content
// matches and is not yet accepted (reserving write budget for binding), calls
// finalizeObservation, and responds 204 No Content or passes ErrContentMismatch
// to problem.
func Upload[A any](files *Files,
	load func(context.Context, A, string) (Target, error),
	finalizeObservation func(context.Context, A, string, Observation) error,
	problem func(context.Context, http.ResponseWriter, error),
) (Handler[A], error) {
	if files == nil || files.store == nil || load == nil || finalizeObservation == nil || problem == nil {
		return nil, configerr.ErrAssembly
	}
	return func(w http.ResponseWriter, r *http.Request, actor A, id string) {
		ctx := r.Context()
		target, err := load(ctx, actor, id)
		if err != nil {
			problem(ctx, w, err)
			return
		}
		if !s3store.ValidKey(target.Key) || target.Size <= 0 {
			problem(ctx, w, errors.Join(ErrStorage, s3store.ErrInvalid))
			return
		}
		body, ok := web.ReadBinary(w, r, min(target.Size, files.limits.PutBytes))
		if !ok {
			return
		}
		seen := Observation{target: target, matches: target.MatchesContent(body)}
		if seen.matches && !target.AlreadyAccepted {
			if err := files.putBeforeBinding(ctx, target.Key, body); err != nil {
				problem(ctx, w, errors.Join(ErrStorage, err))
				return
			}
		}
		if err := finalizeObservation(ctx, actor, id, seen); err != nil {
			problem(ctx, w, err)
			return
		}
		if !seen.matches {
			problem(ctx, w, ErrContentMismatch)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}, nil
}

func (f *Files) putBeforeBinding(ctx context.Context, key string, body []byte) error {
	ctx, cancel := budget.OperationContextWithReserve(ctx, f.store.RequestTimeout(), f.bindReserve)
	defer cancel()
	_, err := f.store.PutVerified(ctx, key, body)
	return err
}
