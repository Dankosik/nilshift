package fileflow

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

// Target describes the reserved S3 object metadata and whether its upload was
// already accepted before this request. Its formatted and logged forms are
// redacted.
type Target struct {
	s3store.Object
	AlreadyAccepted bool
}

// String redacts Target when formatted.
func (Target) String() string { return "[redacted]" }

// GoString redacts Target in %#v formatting.
func (Target) GoString() string { return "fileflow.Target{[redacted]}" }

// LogValue redacts Target in structured logs.
func (Target) LogValue() slog.Value { return slog.StringValue("[redacted]") }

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
// caller's binding transaction. A zero Observation or changed object binding or
// lost acceptance fails closed with ErrBindingChanged; it returns true only
// when uploaded bytes matched and the target is not yet accepted.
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
func Upload[A any](
	files *Files,
	load func(context.Context, A, string) (Target, error),
	finalizeObservation func(context.Context, A, string, Observation) error,
	problem func(context.Context, http.ResponseWriter, error),
) (Handler[A], error) {
	if !files.ready() || load == nil || finalizeObservation == nil || problem == nil {
		return nil, configerr.ErrAssembly
	}
	return func(w http.ResponseWriter, r *http.Request, actor A, id string) {
		ctx := r.Context()
		target, err := load(ctx, actor, id)
		if err != nil {
			problem(ctx, w, err)
			return
		}
		if !validUploadTarget(target) {
			problem(ctx, w, errors.Join(ErrStorage, s3store.ErrInvalid))
			return
		}

		body, ok := web.ReadBinary(w, r, min(target.Size, files.limits.PutBytes))
		if !ok {
			return
		}

		seen := Observation{
			target:  target,
			matches: target.MatchesContent(body),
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
	}, nil
}

func validUploadTarget(target Target) bool {
	return s3store.ValidKey(target.Key) && target.Size > 0
}

func (f *Files) putBeforeBinding(ctx context.Context, key string, body []byte) error {
	ctx, cancel := budget.OperationContextWithReserve(ctx, f.store.RequestTimeout(), f.bindReserve)
	defer cancel()
	_, err := f.store.PutVerified(ctx, key, body)
	return err
}
