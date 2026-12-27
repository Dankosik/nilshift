package worker

import (
	"context"
	"sync"
)

type BeforeIntake func(startup context.Context, ready func(context.Context) bool) error

type Readiness struct {
	mu      sync.Mutex
	check   func(context.Context) bool
	probe   func(context.Context, func(context.Context) bool) bool
	cancel  context.CancelFunc
	active  int
	drained chan struct{}
}

func NewReadiness(ctx context.Context) *Readiness {
	life, cancel := context.WithCancel(ctx)
	return &Readiness{
		cancel:  cancel,
		drained: make(chan struct{}),
		probe: func(ctx context.Context, check func(context.Context) bool) bool {
			if life.Err() != nil || ctx.Err() != nil {
				return false
			}
			probe, stop := context.WithCancel(ctx)
			defer stop()
			unlink := context.AfterFunc(life, stop)
			defer unlink()
			return check(probe) && probe.Err() == nil && life.Err() == nil
		},
	}
}

func (r *Readiness) Start(check func(context.Context) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel != nil {
		r.check = check
	}
}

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
	return r.probe(ctx, check)
}

func (r *Readiness) Close() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
		r.check = nil
		if r.active == 0 {
			close(r.drained)
		}
	}
	return r.drained
}
