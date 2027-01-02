package worker

import (
	"context"
	"sync"
)

var closedReadiness = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// BeforeIntake is invoked during startup before a worker begins pulling work,
// receiving the startup context and the worker's readiness probe function.
type BeforeIntake func(startup context.Context, ready func(context.Context) bool) error

// Readiness is a concurrency-safe readiness gate for background workers.
// Probes return false until [Readiness.Start] installs a check and immediately
// transition back to false once [Readiness.Close] begins draining active calls.
// The zero value fails closed and never blocks on [Readiness.Close].
type Readiness struct {
	mu      sync.Mutex
	check   func(context.Context) bool
	eval    func(context.Context, func(context.Context) bool) bool
	cancel  context.CancelFunc
	active  int
	drained chan struct{}
}

// NewReadiness creates a [Readiness] gate whose probe lifetime is tied to
// parent. Until [Readiness.Start] is called, [Readiness.Ready] returns false.
func NewReadiness(parent context.Context) *Readiness {
	life, cancel := context.WithCancel(parent)
	return &Readiness{
		cancel:  cancel,
		drained: make(chan struct{}),
		eval: func(probeCtx context.Context, check func(context.Context) bool) bool {
			if life.Err() != nil || probeCtx.Err() != nil {
				return false
			}
			callCtx, stop := context.WithCancel(probeCtx)
			defer stop()
			unlink := context.AfterFunc(life, stop)
			defer unlink()
			return check(callCtx) && callCtx.Err() == nil && life.Err() == nil
		},
	}
}

// Start installs the active readiness probe callback. Calls after
// [Readiness.Close] or on a zero-value Readiness are ignored.
func (r *Readiness) Start(check func(context.Context) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel != nil {
		r.check = check
	}
}

// Ready evaluates the installed readiness check with a context canceled when
// either ctx or the gate lifecycle ends. It returns false before
// [Readiness.Start], after [Readiness.Close], or if Close runs while the check
// is in flight.
func (r *Readiness) Ready(ctx context.Context) (ready bool) {
	r.mu.Lock()
	check := r.check
	if check == nil {
		r.mu.Unlock()
		return false
	}
	r.active++
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.active--
		if r.cancel == nil {
			ready = false
			if r.active == 0 {
				close(r.drained)
			}
		}
	}()
	return r.eval(ctx, check)
}

// Close idempotently withdraws readiness, cancels any in-flight probes, and
// returns a channel that closes once all active [Readiness.Ready] calls return.
func (r *Readiness) Close() <-chan struct{} {
	r.mu.Lock()
	cancel := r.cancel
	if cancel != nil {
		r.cancel = nil
		r.check = nil
		if r.active == 0 {
			close(r.drained)
		}
	}
	drained := r.drained
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if drained == nil {
		return closedReadiness
	}
	return drained
}
