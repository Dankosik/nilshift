package proc

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"
)

var (
	ErrRegistration    = errors.New("invalid resource registration")
	ErrAssembly        = errors.New("assembly_failed")
	ErrDrain           = errors.New("resource_drain_failed")
	ErrCleanup         = errors.New("cleanup_failed")
	ErrCleanupTimeout  = errors.New("cleanup_timeout")
	errCleanupCanceled = errors.New("cleanup_canceled")
)

type StartupError struct{ Primary, Cleanup error }

func (*StartupError) Error() string     { return "startup and cleanup failed" }
func (e *StartupError) Unwrap() []error { return []error{e.Primary, e.Cleanup} }

func CheckStartup(ctx context.Context, err error) error {
	cause := ctx.Err()
	if err == nil {
		return cause
	}
	if cause == nil || errors.Is(err, cause) {
		return err
	}
	return errors.Join(err, cause)
}

func StartupResult(primary, cleanup error) error {
	if primary == nil {
		return cleanup
	}
	if cleanup == nil {
		return primary
	}
	return &StartupError{Primary: primary, Cleanup: cleanup}
}

func ServerResult(primary, cleanup, serveErr error) error {
	if errors.Is(primary, serveErr) {
		return errors.Join(primary, cleanup)
	}
	return StartupResult(primary, cleanup)
}

func ShutdownCause(err, drainTimeout error) error {
	for _, cause := range []error{drainTimeout, ErrDrain, ErrCleanupTimeout, errCleanupCanceled, ErrCleanup} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	return nil
}

type Scope struct {
	resources *Resources
}

type Resources struct {
	mu              sync.Mutex
	sealed          bool
	checks          []func(context.Context) error
	drains, cleanup []func(context.Context) error
	stopping        chan struct{}
	stop, close     sync.Once
	err             error
}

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

func (s *Scope) register(step func(context.Context) error, list func(*Resources) *[]func(context.Context) error) error {
	if s == nil || s.resources == nil || step == nil {
		return ErrRegistration
	}
	r := s.resources
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		return ErrRegistration
	}
	steps := list(r)
	*steps = append(*steps, step)
	return nil
}

func (s *Scope) Require(check func(context.Context) error) error {
	return s.register(check, func(r *Resources) *[]func(context.Context) error { return &r.checks })
}

func (s *Scope) OnClose(release func(context.Context) error) error {
	return s.register(release, func(r *Resources) *[]func(context.Context) error { return &r.cleanup })
}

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

func (s *Scope) OwnCloser(c io.Closer) error {
	if c == nil {
		return ErrRegistration
	}
	if err := s.OnClose(func(context.Context) error { return c.Close() }); err != nil {
		return errors.Join(err, c.Close())
	}
	return nil
}

func (s *Scope) OnDrain(wait func(context.Context) error) error {
	return s.register(wait, func(r *Resources) *[]func(context.Context) error { return &r.drains })
}

func (s *Scope) Stopping() <-chan struct{} {
	return s.resources.stopping
}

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

func (r *Resources) Stop() {
	r.stop.Do(func() { close(r.stopping) })
}

func (r *Resources) CheckStartupAccess(ctx context.Context) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrAssembly
		}
	}()
	return r.CheckAccess(ctx)
}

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

func (r *Resources) Close(ctx context.Context) error {
	r.Stop()
	r.close.Do(func() {
		r.err = r.shutdown(ctx)
	})
	return r.err
}

func CleanupContext(parent context.Context, shutdownDeadline time.Time, maxWait time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maxWait)
	if !shutdownDeadline.IsZero() && shutdownDeadline.Before(deadline) {
		deadline = shutdownDeadline
	}
	return context.WithDeadline(context.WithoutCancel(parent), deadline)
}

func CanReleaseDependencies(err error) bool {
	return !errors.Is(err, ErrDrain) && !cleanupInterrupted(err)
}

func cleanupInterrupted(err error) bool {
	return errors.Is(err, ErrCleanupTimeout) || errors.Is(err, errCleanupCanceled)
}

func (r *Resources) shutdown(ctx context.Context) error {
	for _, wait := range r.drains {
		if err := run(ctx, wait); err != nil {
			return errors.Join(ErrDrain, err)
		}
	}
	var result error
	for _, release := range slices.Backward(r.cleanup) {
		if err := run(ctx, release); err != nil {
			result = errors.Join(result, ErrCleanup, err)
			if cleanupInterrupted(err) {
				break
			}
		}
	}
	return result
}

func run(ctx context.Context, step func(context.Context) error) error {
	deadline, timed := ctx.Deadline()
	interruption := func() error {
		err := ctx.Err()
		if errors.Is(err, context.Canceled) {
			return errors.Join(errCleanupCanceled, context.Canceled)
		}
		if err != nil || timed && !time.Now().Before(deadline) {
			return ErrCleanupTimeout
		}
		return nil
	}
	if err := interruption(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		if err := interruption(); err != nil {
			done <- err
			return
		}
		done <- step(ctx)
	}()
	select {
	case <-ctx.Done():
		return interruption()
	case err := <-done:
		if cause := interruption(); cause != nil {
			return errors.Join(cause, err)
		}
		return err
	}
}
