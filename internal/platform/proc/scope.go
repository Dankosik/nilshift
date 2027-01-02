// Package proc provides Layer 2 process resource assembly, readiness checking,
// bounded drain, and reverse-order cleanup.
//
// Resources are registered on a Scope during Assemble or Open and become sealed
// once assembly returns. Closing Resources signals stopping, runs drain hooks in
// registration order, and releases cleanup hooks in reverse order only when all
// drains succeed.
package proc

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"example.com/backend/internal/platform/internal/drain"
)

var (
	// ErrRegistration reports an invalid registration call (nil scope or hook)
	// or a registration attempted after Assemble has sealed the scope.
	ErrRegistration = errors.New("invalid resource registration")
	// ErrAssembly reports an assembly failure, including a recovered panic during
	// assembly or startup access checks, a pre-seal CheckAccess call, or invalid
	// arguments passed to Open.
	ErrAssembly = errors.New("assembly_failed")
	// ErrDrain is joined into Resources.Close errors when any drain hook fails,
	// indicating that cleanup hooks were skipped to keep dependencies available.
	ErrDrain = drain.ErrDrain
	// ErrCleanup is joined into Resources.Close errors when a cleanup hook fails.
	ErrCleanup = errors.New("cleanup_failed")
	// ErrCleanupTimeout reports that a drain or cleanup step reached its context
	// deadline before finishing.
	ErrCleanupTimeout  = errors.New("cleanup_timeout")
	errCleanupCanceled = errors.New("cleanup_canceled")
)

// Scope collects readiness checks, drain waits, and cleanup hooks during
// Assemble or Open. Registration methods are safe for concurrent use until
// assembly completes and seals the scope.
type Scope struct {
	resources *Resources
}

type steps []func(context.Context) error

// Resources manages the lifecycle of resources registered on a Scope.
// Stop, CheckAccess, and Close are safe for concurrent use.
type Resources struct {
	mu      sync.Mutex
	sealed  bool
	checks  steps
	drains  steps
	cleanup steps

	stopping chan struct{}
	stop     sync.Once
	close    sync.Once
	closeErr error
}

// Assemble runs build with a fresh Scope and seals it before returning.
// Panics in build are recovered and returned as ErrAssembly. Assemble always
// returns a non-nil Resources (signaling Stop on failure); callers remain
// responsible for calling Resources.Close to unwind partial registrations.
func Assemble(build func(*Scope) error) (resources *Resources, err error) {
	resources = &Resources{stopping: make(chan struct{})}
	defer func() {
		resources.mu.Lock()
		resources.sealed = true
		resources.mu.Unlock()
		if recover() != nil {
			err = ErrAssembly
		}
		if err != nil {
			resources.Stop()
		}
	}()
	return resources, build(&Scope{resources: resources})
}

func (s *Scope) register(step func(context.Context) error, list func(*Resources) *steps) error {
	if s == nil || s.resources == nil || step == nil {
		return ErrRegistration
	}
	r := s.resources
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		return ErrRegistration
	}
	dst := list(r)
	*dst = append(*dst, step)
	return nil
}

// Require registers a readiness check executed sequentially by CheckAccess in
// registration order. Returns ErrRegistration if s or check is nil or sealed.
func (s *Scope) Require(check func(context.Context) error) error {
	return s.register(check, func(r *Resources) *steps { return &r.checks })
}

// OnDrain registers a drain hook executed sequentially by Resources.Close in
// registration order before any cleanup hook runs. Returns ErrRegistration if
// s or wait is nil or sealed.
func (s *Scope) OnDrain(wait func(context.Context) error) error {
	return s.register(wait, func(r *Resources) *steps { return &r.drains })
}

// OnClose registers a cleanup hook executed by Resources.Close in reverse
// registration order after all drains succeed. Returns ErrRegistration if s or
// release is nil or sealed.
func (s *Scope) OnClose(release func(context.Context) error) error {
	return s.register(release, func(r *Resources) *steps { return &r.cleanup })
}

// OwnClose transfers ownership of release to s by registering it with OnClose.
// If registration fails, release is invoked immediately so the caller does not
// leak the resource.
func (s *Scope) OwnClose(release func()) error {
	if release == nil {
		return ErrRegistration
	}
	err := s.OnClose(func(context.Context) error {
		release()
		return nil
	})
	if err != nil {
		release()
	}
	return err
}

// OwnCloser transfers ownership of c to s by registering c.Close with OnClose.
// If registration fails, c.Close is called immediately and joined with the
// registration error.
func (s *Scope) OwnCloser(c io.Closer) error {
	if c == nil {
		return ErrRegistration
	}
	if err := s.OnClose(func(context.Context) error { return c.Close() }); err != nil {
		return errors.Join(err, c.Close())
	}
	return nil
}

// Stopping returns a channel that is closed when Resources.Stop or
// Resources.Close is called.
func (s *Scope) Stopping() <-chan struct{} {
	return s.resources.stopping
}

// CheckAccess runs all registered readiness checks after Assemble has sealed s.
// Returns ErrAssembly if called before assembly finishes.
func (s *Scope) CheckAccess(ctx context.Context) error {
	r := s.resources
	r.mu.Lock()
	sealed := r.sealed
	r.mu.Unlock()
	if !sealed {
		return ErrAssembly
	}
	return r.CheckAccess(ctx)
}

// Stop closes the Stopping channel at most once to signal that shutdown has
// begun.
func (r *Resources) Stop() {
	r.stop.Do(func() { close(r.stopping) })
}

// CheckStartupAccess runs CheckAccess during startup and converts any panic
// from a check into ErrAssembly.
func (r *Resources) CheckStartupAccess(ctx context.Context) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrAssembly
		}
	}()
	return r.CheckAccess(ctx)
}

// CheckAccess runs registered readiness checks in registration order.
// It stops early and returns context.Canceled once Stop has been called, or
// ctx.Err() if ctx expires.
func (r *Resources) CheckAccess(ctx context.Context) error {
	for _, check := range r.checks {
		if err := r.accessErr(ctx); err != nil {
			return err
		}
		if err := check(ctx); err != nil {
			return err
		}
	}
	return r.accessErr(ctx)
}

func (r *Resources) accessErr(ctx context.Context) error {
	select {
	case <-r.stopping:
		return context.Canceled
	default:
		return ctx.Err()
	}
}

// Close signals Stop, drains hooks in registration order, and — only if all
// drains succeed — runs cleanup hooks in reverse order under ctx. If a cleanup
// step times out or is canceled, remaining dependencies are left open. Close
// executes shutdown at most once and returns the cached error on repeat calls.
func (r *Resources) Close(ctx context.Context) error {
	r.Stop()
	r.close.Do(func() {
		r.closeErr = r.shutdown(ctx)
	})
	return r.closeErr
}

// CleanupContext derives an uncancelable context from parent bounded by maxWait
// and clamped to shutdownDeadline when non-zero. Callers must call the returned
// CancelFunc.
func CleanupContext(parent context.Context, shutdownDeadline time.Time, maxWait time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maxWait)
	if !shutdownDeadline.IsZero() && shutdownDeadline.Before(deadline) {
		deadline = shutdownDeadline
	}
	return context.WithDeadline(context.WithoutCancel(parent), deadline)
}

// CanReleaseDependencies reports whether err permits releasing downstream
// dependencies. It returns false when err matches drainTimeout, ErrDrain,
// ErrCleanupTimeout, or cleanup cancellation.
func CanReleaseDependencies(err, drainTimeout error) bool {
	return (drainTimeout == nil || !errors.Is(err, drainTimeout)) &&
		!errors.Is(err, ErrDrain) &&
		!errors.Is(err, ErrCleanupTimeout) &&
		!errors.Is(err, errCleanupCanceled)
}

func (r *Resources) shutdown(ctx context.Context) error {
	var result error
	for _, wait := range r.drains {
		if err := runStep(ctx, wait); err != nil {
			result = errors.Join(result, err)
			if ctx.Err() != nil {
				break
			}
		}
	}
	if result != nil {
		return errors.Join(ErrDrain, result)
	}
	for _, release := range slices.Backward(r.cleanup) {
		err := runStep(ctx, release)
		if err == nil {
			continue
		}
		result = errors.Join(result, ErrCleanup, err)
		if !CanReleaseDependencies(err, nil) {
			break
		}
	}
	return result
}

func runStep(ctx context.Context, step func(context.Context) error) error {
	if err := cleanupContextErr(ctx); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		err := cleanupContextErr(ctx)
		if err == nil {
			err = step(ctx)
		}
		done <- err
	}()
	select {
	case <-ctx.Done():
		return cleanupContextErr(ctx)
	case err := <-done:
		if cause := cleanupContextErr(ctx); cause != nil {
			return errors.Join(cause, err)
		}
		return err
	}
}

func cleanupContextErr(ctx context.Context) error {
	err := ctx.Err()
	if errors.Is(err, context.Canceled) {
		return errors.Join(errCleanupCanceled, context.Canceled)
	}
	deadline, timed := ctx.Deadline()
	if err != nil || timed && !time.Now().Before(deadline) {
		return ErrCleanupTimeout
	}
	return nil
}
