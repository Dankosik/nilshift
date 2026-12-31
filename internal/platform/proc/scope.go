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
	ErrRegistration    = errors.New("invalid resource registration")
	ErrAssembly        = errors.New("assembly_failed")
	ErrDrain           = drain.ErrDrain
	ErrCleanup         = errors.New("cleanup_failed")
	ErrCleanupTimeout  = errors.New("cleanup_timeout")
	errCleanupCanceled = errors.New("cleanup_canceled")
)

type Scope struct {
	resources *Resources
}

type steps []func(context.Context) error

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

func (s *Scope) Require(check func(context.Context) error) error {
	return s.register(check, func(r *Resources) *steps { return &r.checks })
}

func (s *Scope) OnDrain(wait func(context.Context) error) error {
	return s.register(wait, func(r *Resources) *steps { return &r.drains })
}

func (s *Scope) OnClose(release func(context.Context) error) error {
	return s.register(release, func(r *Resources) *steps { return &r.cleanup })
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
		r.closeErr = r.shutdown(ctx)
	})
	return r.closeErr
}

func CleanupContext(parent context.Context, shutdownDeadline time.Time, maxWait time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maxWait)
	if !shutdownDeadline.IsZero() && shutdownDeadline.Before(deadline) {
		deadline = shutdownDeadline
	}
	return context.WithDeadline(context.WithoutCancel(parent), deadline)
}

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
