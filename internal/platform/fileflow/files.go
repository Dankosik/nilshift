package fileflow

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

var (
	ErrBindingChanged  = errors.New("file binding changed")
	ErrContentMismatch = errors.New("file content mismatch")
	ErrStorage         = errors.New("file storage failed")
)

type Limits struct {
	PutBytes, ReadBytes int64
}

type Files struct {
	store       *s3store.Store
	limits      Limits
	bindReserve time.Duration
}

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
		bindReserve: max(write.Reserve(), write.FullReserve()),
	}, nil
}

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

type Target struct {
	s3store.Object
	AlreadyAccepted bool
}

type Observation struct {
	target  Target
	matches bool
}

func (Observation) String() string       { return "[redacted]" }
func (Observation) GoString() string     { return "fileflow.Observation{[redacted]}" }
func (Observation) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (o Observation) ShouldBind(current Target) (bool, error) {
	lostAcceptance := o.target.AlreadyAccepted && !current.AlreadyAccepted
	if o.target.Key == "" || current.Object != o.target.Object || lostAcceptance {
		return false, ErrBindingChanged
	}
	return o.matches && !current.AlreadyAccepted, nil
}

type Handler[A any] func(http.ResponseWriter, *http.Request, A, string)

func Upload[A any](files *Files,
	load func(context.Context, A, string) (Target, error),
	finalizeObservation func(context.Context, A, string, Observation) error,
	problem func(context.Context, http.ResponseWriter, error),
) Handler[A] {
	return func(w http.ResponseWriter, r *http.Request, actor A, id string) {
		if files == nil || files.store == nil || load == nil || finalizeObservation == nil || problem == nil {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		ctx := r.Context()
		target, err := load(ctx, actor, id)
		if err != nil {
			problem(ctx, w, err)
			return
		}
		if target.Key == "" || target.Size <= 0 {
			problem(ctx, w, errors.Join(ErrStorage, s3store.ErrInvalid))
			return
		}
		body, ok := web.ReadBinary(w, r, min(target.Size, files.limits.PutBytes))
		if !ok {
			return
		}
		seen := Observation{
			target:  target,
			matches: int64(len(body)) == target.Size && sha256.Sum256(body) == target.SHA256,
		}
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
	}
}

func (f *Files) putBeforeBinding(ctx context.Context, key string, body []byte) error {
	ctx, cancel := budget.OperationContextWithReserve(ctx, f.store.RequestTimeout(), f.bindReserve)
	defer cancel()
	_, err := f.store.PutVerified(ctx, key, body)
	return err
}
