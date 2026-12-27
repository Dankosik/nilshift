package fileflow

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

var (
	ErrBindingChanged = errors.New("file binding changed")
	ErrStorage        = errors.New("file storage failed")
)

type Limits struct {
	PutBytes, ReadBytes int64
	BindReserve         time.Duration
}

type Files struct {
	store   *s3store.Store
	limits  Limits
	timeout time.Duration
}

func Attach(scope *proc.Scope, cfg s3store.Config, limits Limits) (*Files, error) {
	if limits.PutBytes <= 0 || limits.ReadBytes < limits.PutBytes || limits.BindReserve <= 0 {
		return nil, s3store.ErrConfig.Field("StorageLimits", configerr.Conflict)
	}
	store, err := s3store.New(cfg)
	if err != nil {
		return nil, err
	}
	if err := scope.OnClose(func(context.Context) error { store.CloseIdleConnections(); return nil }); err != nil {
		store.CloseIdleConnections()
		return nil, err
	}
	return &Files{store: store, limits: limits, timeout: time.Duration(cfg.RequestTimeoutMillis) * time.Millisecond}, nil
}

func (f *Files) ReadAuthorized(ctx context.Context, visible func(context.Context) (s3store.ObjectVersion, error)) ([]byte, error) {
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

type Target struct {
	Key      string
	Size     int64
	SHA256   [sha256.Size]byte
	Accepted bool
}

type Observation struct {
	matches bool
	object  s3store.ObjectVersion
}

func (o Observation) Matches() bool { return o.matches }
func (o Observation) Verified() (s3store.ObjectVersion, bool) {
	return o.object, o.object.VersionID != ""
}

type Handler[A any] func(http.ResponseWriter, *http.Request, A, string)

func Upload[A any](files *Files,
	load func(context.Context, A, string) (Target, error),
	bind func(context.Context, A, string, Observation) error,
	problem func(context.Context, http.ResponseWriter, error),
) Handler[A] {
	return func(w http.ResponseWriter, r *http.Request, actor A, id string) {
		if files == nil || files.store == nil || load == nil || bind == nil || problem == nil {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		ctx := r.Context()
		target, err := load(ctx, actor, id)
		if err != nil {
			problem(ctx, w, err)
			return
		}
		body, ok := web.ReadBinary(w, r, min(target.Size, files.limits.PutBytes))
		if !ok {
			return
		}
		seen := Observation{matches: int64(len(body)) == target.Size && sha256.Sum256(body) == target.SHA256}
		if seen.matches && !target.Accepted {
			seen.object, err = files.put(ctx, target.Key, body)
			if err != nil {
				problem(ctx, w, errors.Join(ErrStorage, err))
				return
			}
		}
		if err := bind(ctx, actor, id, seen); err != nil {
			problem(ctx, w, err)
			return
		}
		if !seen.matches {
			web.Problem(w, http.StatusUnprocessableEntity)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (f *Files) put(ctx context.Context, key string, body []byte) (s3store.ObjectVersion, error) {
	end := time.Now().Add(f.timeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Add(-f.limits.BindReserve).Before(end) {
		end = deadline.Add(-f.limits.BindReserve)
	}
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	if err := f.store.CheckVersioning(ctx); err != nil {
		return s3store.ObjectVersion{}, err
	}
	return f.store.PutVerified(ctx, key, body)
}
