package proc_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/proc"
)

func TestShutdownCausePrioritizesUnfinishedWork(t *testing.T) {
	transport := errors.New("transport timeout")
	for _, tc := range []struct{ err, want error }{
		{errors.Join(proc.ErrCleanup, proc.ErrCleanupTimeout, proc.ErrDrain, transport), transport},
		{errors.Join(proc.ErrCleanup, proc.ErrCleanupTimeout, proc.ErrDrain), proc.ErrDrain},
		{errors.Join(proc.ErrCleanup, proc.ErrCleanupTimeout), proc.ErrCleanupTimeout},
		{proc.ErrCleanup, proc.ErrCleanup},
		{proc.ErrAssembly, nil},
	} {
		if got := proc.ShutdownCause(tc.err, transport); !errors.Is(got, tc.want) {
			t.Errorf("shutdown cause of %v = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestServerResultPreservesStartupAndServePhases(t *testing.T) {
	startup := errors.New("startup")
	serve := errors.New("serve")
	cleanup := errors.New("cleanup")
	err := proc.ServerResult(startup, cleanup, serve)
	failure, ok := errors.AsType[*proc.StartupError](err)
	if !ok || !errors.Is(failure.Primary, startup) || !errors.Is(failure.Cleanup, cleanup) || !errors.Is(err, startup) || !errors.Is(err, cleanup) {
		t.Fatalf("startup and cleanup: %v", err)
	}
	err = proc.ServerResult(errors.Join(serve, startup), cleanup, serve)
	if _, ok := errors.AsType[*proc.StartupError](err); ok || !errors.Is(err, serve) || !errors.Is(err, cleanup) {
		t.Fatalf("serve and cleanup: %v", err)
	}
	for _, err := range []error{proc.ServerResult(startup, nil, serve), proc.ServerResult(nil, cleanup, serve)} {
		if _, ok := errors.AsType[*proc.StartupError](err); ok || err == nil {
			t.Fatalf("single failure: %v", err)
		}
	}
	if err := proc.ServerResult(nil, nil, serve); err != nil {
		t.Fatal(err)
	}
}

func TestCheckStartup(t *testing.T) {
	refused := errors.New("refused")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := proc.CheckStartup(t.Context(), nil); err != nil {
		t.Fatalf("active nil: %v", err)
	}
	if err := proc.CheckStartup(canceled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled nil: %v", err)
	}
	if err := proc.CheckStartup(t.Context(), refused); !errors.Is(err, refused) || errors.Is(err, context.Canceled) || err.Error() != refused.Error() {
		t.Fatalf("active error: %v", err)
	}
	wrapped := errors.Join(refused, context.Canceled)
	if err := proc.CheckStartup(canceled, wrapped); !errors.Is(err, refused) || !errors.Is(err, context.Canceled) || err.Error() != wrapped.Error() {
		t.Fatalf("already canceled error: %v", err)
	}
	joined := proc.CheckStartup(canceled, refused)
	if !errors.Is(joined, refused) || !errors.Is(joined, context.Canceled) {
		t.Fatalf("canceled with refusal: %v", joined)
	}
}

func TestResourcesFrozenAfterAssembly(t *testing.T) {
	var saved *proc.Scope
	var closed []int
	var calls int
	down := errors.New("down")
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		saved = extra
		if extra.CheckAccess(t.Context()) == nil {
			t.Fatal("access permitted during assembly")
		}
		if err := extra.OnClose(func(context.Context) error { closed = append(closed, 1); return nil }); err != nil {
			return err
		}
		if err := extra.OnClose(func(context.Context) error { closed = append(closed, 2); return down }); err != nil {
			return err
		}
		if err := extra.OnDrain(func(context.Context) error { <-extra.Stopping(); closed = append(closed, 0); return nil }); err != nil {
			return err
		}
		return extra.Require(func(context.Context) error {
			calls++
			if calls == 1 {
				return down
			}
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if saved.Require(func(context.Context) error { return down }) == nil || saved.OnClose(func(context.Context) error { return nil }) == nil {
		t.Fatal("late registration accepted")
	}
	if !errors.Is(resources.CheckAccess(t.Context()), down) || saved.CheckAccess(t.Context()) != nil || calls != 2 {
		t.Fatal("expected current access once per check")
	}
	resources.Stop()
	for _, check := range []func(context.Context) error{saved.CheckAccess, resources.CheckAccess} {
		if err := check(t.Context()); !errors.Is(err, context.Canceled) || calls != 2 {
			t.Fatalf("check after stop: err=%v calls=%d", err, calls)
		}
	}
	for range 2 {
		if err := resources.Close(t.Context()); !errors.Is(err, down) || !errors.Is(err, proc.ErrCleanup) {
			t.Fatalf("close: %v", err)
		}
	}
	if !slices.Equal(closed, []int{0, 2, 1}) {
		t.Fatalf("cleanup order %v", closed)
	}
}

func TestStopDuringAccessCheck(t *testing.T) {
	for _, checks := range []int{1, 2} {
		var resources *proc.Resources
		calls := 0
		resources, err := proc.Assemble(func(s *proc.Scope) error {
			for range checks {
				if err := s.Require(func(context.Context) error {
					calls++
					resources.Stop()
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := resources.CheckAccess(ctx); !errors.Is(err, context.Canceled) || calls != 0 {
			t.Fatalf("canceled probe: err=%v calls=%d", err, calls)
		}
		if err := resources.CheckAccess(t.Context()); !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("stop during probe with %d checks: err=%v calls=%d", checks, err, calls)
		}
	}
}

func TestOwnCloseTransfersRelease(t *testing.T) {
	var saved *proc.Scope
	var closed []int
	failed := errors.New("assembly failed")
	r, err := proc.Assemble(func(s *proc.Scope) error {
		saved = s
		if !errors.Is(s.OwnClose(nil), proc.ErrRegistration) {
			t.Fatal("nil release accepted")
		}
		if err := s.OwnClose(func() { closed = append(closed, 1) }); err != nil {
			return err
		}
		if err := s.OwnClose(func() { closed = append(closed, 2) }); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) || len(closed) != 0 {
		t.Fatalf("assemble: %v, releases: %v", err, closed)
	}
	if err := saved.OwnClose(func() { closed = append(closed, 3) }); !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("sealed scope: %v", err)
	}
	var missing *proc.Scope
	if err := missing.OwnClose(func() { closed = append(closed, 4) }); !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope: %v", err)
	}
	if !slices.Equal(closed, []int{3, 4}) {
		t.Fatalf("immediate releases: %v", closed)
	}
	for range 2 {
		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(closed, []int{3, 4, 2, 1}) {
		t.Fatalf("final releases: %v", closed)
	}
}

type closeFunc func() error

func (f closeFunc) Close() error { return f() }

func TestOwnCloserTransfersReleaseAndItsError(t *testing.T) {
	var scope *proc.Scope
	var closed []string
	failed := errors.New("close failed")
	resources, err := proc.Assemble(func(s *proc.Scope) error {
		scope = s
		if !errors.Is(s.OwnCloser(nil), proc.ErrRegistration) {
			t.Fatal("nil closer accepted")
		}
		return s.OwnCloser(closeFunc(func() error {
			closed = append(closed, "owned")
			return failed
		}))
	})
	if err != nil {
		t.Fatal(err)
	}
	err = scope.OwnCloser(closeFunc(func() error {
		closed = append(closed, "refused")
		return failed
	}))
	if !errors.Is(err, proc.ErrRegistration) || !errors.Is(err, failed) || !slices.Equal(closed, []string{"refused"}) {
		t.Fatalf("refusal: %v, releases: %v", err, closed)
	}
	for range 2 {
		if err := resources.Close(t.Context()); !errors.Is(err, proc.ErrCleanup) || !errors.Is(err, failed) {
			t.Fatalf("cleanup: %v", err)
		}
	}
	if !slices.Equal(closed, []string{"refused", "owned"}) {
		t.Fatalf("releases: %v", closed)
	}
}

func TestCleanupContextKeepsValuesAndUsesEarliestDeadline(t *testing.T) {
	type key struct{}
	for _, tc := range []struct {
		name       string
		drainAfter time.Duration
		wait       time.Duration
	}{
		{name: "no drain deadline", wait: 3 * time.Second},
		{name: "earlier drain deadline", drainAfter: 2 * time.Second, wait: 2 * time.Second},
		{name: "later drain deadline", drainAfter: 4 * time.Second, wait: 3 * time.Second},
		{name: "expired drain deadline", drainAfter: -time.Second, wait: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				now := time.Now()
				parent, cancel := context.WithDeadline(context.WithValue(t.Context(), key{}, "owner"), now.Add(time.Second))
				cancel()
				var drain time.Time
				if tc.drainAfter != 0 {
					drain = now.Add(tc.drainAfter)
				}
				ctx, cancel := proc.CleanupContext(parent, drain, 3*time.Second)
				defer cancel()
				if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(now.Add(tc.wait)) {
					t.Fatalf("deadline: %v, want %v", deadline, now.Add(tc.wait))
				}
				if got := ctx.Value(key{}); got != "owner" {
					t.Fatalf("context value: %v", got)
				}
				if tc.wait < 0 {
					if err := ctx.Err(); err != context.DeadlineExceeded {
						t.Fatalf("expired deadline: %v", err)
					}
				} else if err := ctx.Err(); err != nil {
					t.Fatalf("parent cancellation reached cleanup: %v", err)
				}
			})
		})
	}
}

func TestCanReleaseDependencies(t *testing.T) {
	drainTimeout := errors.New("transport timeout")
	serve := errors.New("serve failed")
	for _, tc := range []struct {
		name    string
		err     error
		timeout error
		want    bool
	}{
		{name: "successful cleanup", want: true},
		{name: "normal shutdown", timeout: drainTimeout, want: true},
		{name: "canceled process", err: context.Canceled, timeout: drainTimeout, want: true},
		{name: "serve failure", err: serve, timeout: drainTimeout, want: true},
		{name: "transport timed out", err: errors.Join(serve, drainTimeout), timeout: drainTimeout},
		{name: "completed cleanup with error", err: errors.Join(proc.ErrCleanup, errors.New("release failed")), want: true},
		{name: "failed drain", err: errors.Join(proc.ErrDrain, errors.New("reader still running"))},
		{name: "cleanup timed out", err: errors.Join(proc.ErrCleanup, proc.ErrCleanupTimeout)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := proc.CanReleaseDependencies(tc.err, tc.timeout); got != tc.want {
				t.Fatalf("release allowed: %t, want %t", got, tc.want)
			}
		})
	}
}

func TestUnconfirmedDrainKeepsClientsOpen(t *testing.T) {
	refused := errors.New("reader still running")
	closed := false
	r, err := proc.Assemble(func(s *proc.Scope) error {
		if !errors.Is(s.Require(nil), proc.ErrRegistration) || !errors.Is(s.OnClose(nil), proc.ErrRegistration) || !errors.Is(s.OnDrain(nil), proc.ErrRegistration) {
			t.Fatal("nil callback accepted")
		}
		if err := s.OnDrain(func(context.Context) error { return refused }); err != nil {
			return err
		}
		return s.OnClose(func(context.Context) error { closed = true; return nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err = r.Close(t.Context())
		if !errors.Is(err, proc.ErrDrain) || !errors.Is(err, refused) || errors.Is(err, proc.ErrCleanupTimeout) || closed {
			t.Fatalf("close=%v, closed=%t", err, closed)
		}
	}
}

func TestDrainPreservesFirstFailureAndLaterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := errors.New("reader refused to stop")
		closed := false
		resources, err := proc.Assemble(func(s *proc.Scope) error {
			if err := s.OwnClose(func() { closed = true }); err != nil {
				return err
			}
			if err := s.OnDrain(func(context.Context) error { return failed }); err != nil {
				return err
			}
			return s.OnDrain(func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err = resources.Close(ctx)
		if !errors.Is(err, failed) || !errors.Is(err, proc.ErrDrain) || !errors.Is(err, proc.ErrCleanupTimeout) || closed {
			t.Fatalf("drain = %v, released = %t", err, closed)
		}
	})
}

func TestFailedChildDrainKeepsParentDependencyOpen(t *testing.T) {
	busy := errors.New("reader still running")
	child, err := proc.Assemble(func(s *proc.Scope) error {
		return s.OnDrain(func(context.Context) error { return busy })
	})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	parent, err := proc.Assemble(func(s *proc.Scope) error {
		if err := s.OwnClose(func() { closed = true }); err != nil {
			return err
		}
		return s.OnClose(child.Close)
	})
	if err != nil {
		t.Fatal(err)
	}
	err = parent.Close(t.Context())
	if !errors.Is(err, proc.ErrDrain) || !errors.Is(err, busy) || closed {
		t.Fatalf("parent close=%v, dependency closed=%t", err, closed)
	}
}

type pendingDeadline struct {
	context.Context
	deadline time.Time
}

func (c pendingDeadline) Deadline() (time.Time, bool) { return c.deadline, true }

func TestReleaseAtDeadlineBeforeTimerNotification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := pendingDeadline{t.Context(), time.Now().Add(time.Second)}
		refused := errors.New("release failed")
		r, err := proc.Assemble(func(s *proc.Scope) error {
			return s.OnClose(func(context.Context) error {
				time.Sleep(time.Second)
				return refused
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		err = r.Close(ctx)
		if !errors.Is(err, refused) || !errors.Is(err, proc.ErrCleanupTimeout) || proc.CanReleaseDependencies(err, nil) {
			t.Fatalf("release at deadline: %v", err)
		}
	})
}

func TestCanceledCleanupKeepsDependencies(t *testing.T) {
	for _, before := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		released := false
		r, err := proc.Assemble(func(s *proc.Scope) error {
			if err := s.OwnClose(func() { released = true }); err != nil {
				return err
			}
			return s.OwnClose(cancel)
		})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if before {
			cancel()
		}
		err = r.Close(ctx)
		cancel()
		cause := proc.ShutdownCause(err, errors.New("transport timeout"))
		if !errors.Is(err, context.Canceled) || errors.Is(err, proc.ErrCleanupTimeout) ||
			cause == nil || cause.Error() != "cleanup_canceled" || proc.CanReleaseDependencies(err, nil) || released {
			t.Fatalf("cancel before close=%t: close=%v cause=%v released=%t", before, err, cause, released)
		}
	}
}

func TestBlockedStepCannotResumeShutdown(t *testing.T) {
	for _, step := range []string{"drain", "close"} {
		t.Run(step, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				calls := 0
				var closed bool
				r, err := proc.Assemble(func(s *proc.Scope) error {
					if err := s.OnClose(func(context.Context) error { closed = true; return nil }); err != nil {
						return err
					}
					register := s.OnDrain
					if step == "close" {
						register = s.OnClose
					}
					return register(func(context.Context) error {
						calls++
						<-release
						return nil
					})
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err = r.Close(ctx)
				close(release)
				synctest.Wait()
				if calls != 1 || !errors.Is(err, proc.ErrCleanupTimeout) || errors.Is(err, proc.ErrDrain) != (step == "drain") || closed {
					t.Fatalf("close=%v, calls=%d, closed=%t", err, calls, closed)
				}
				if again := r.Close(t.Context()); !errors.Is(again, proc.ErrCleanupTimeout) || calls != 1 || closed {
					t.Fatalf("second close=%v, calls=%d, closed=%t", again, calls, closed)
				}
			})
		})
	}
}

func TestNilAndZeroScopeAndResourcesFailClosed(t *testing.T) {
	resources, err := proc.Assemble(nil)
	if resources == nil || !errors.Is(err, proc.ErrAssembly) {
		t.Fatalf("Assemble(nil) = (%v, %v), want non-nil Resources and ErrAssembly", resources, err)
	}
	if err := resources.CheckAccess(t.Context()); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckAccess after Assemble(nil) = %v, want Canceled", err)
	}

	for name, scope := range map[string]*proc.Scope{
		"nil_scope":  nil,
		"zero_scope": {},
	} {
		t.Run(name, func(t *testing.T) {
			select {
			case <-scope.Stopping():
			default:
				t.Fatal("uninitialized scope Stopping() channel not closed")
			}
			if err := scope.CheckAccess(t.Context()); !errors.Is(err, proc.ErrAssembly) {
				t.Fatalf("CheckAccess = %v, want ErrAssembly", err)
			}
		})
	}

	for name, res := range map[string]*proc.Resources{
		"nil_resources":  nil,
		"zero_resources": {},
	} {
		t.Run(name, func(t *testing.T) {
			res.Stop()
			if err := res.CheckAccess(t.Context()); !errors.Is(err, proc.ErrAssembly) {
				t.Fatalf("CheckAccess = %v, want ErrAssembly", err)
			}
			if err := res.CheckStartupAccess(t.Context()); !errors.Is(err, proc.ErrAssembly) {
				t.Fatalf("CheckStartupAccess = %v, want ErrAssembly", err)
			}
			if err := res.Close(t.Context()); err != nil {
				t.Fatalf("Close = %v, want nil", err)
			}
		})
	}

	drained := false
	released := false
	live, err := proc.Assemble(func(s *proc.Scope) error {
		if err := s.OnDrain(func(context.Context) error { drained = true; return nil }); err != nil {
			return err
		}
		return s.OwnClose(func() { released = true })
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := live.CheckAccess(nil); !errors.Is(err, proc.ErrAssembly) { //nolint:staticcheck // SA1012: verify nil context fails closed
		t.Fatalf("CheckAccess(nil) = %v, want ErrAssembly", err)
	}
	closeErr := live.Close(nil) //nolint:staticcheck // SA1012: verify nil context fails closed
	if !errors.Is(closeErr, proc.ErrDrain) || !errors.Is(closeErr, context.Canceled) || proc.CanReleaseDependencies(closeErr, nil) || drained || released {
		t.Fatalf("Close(nil) = %v, drained=%t, released=%t", closeErr, drained, released)
	}
}

func TestDrainStopsAtDeadlineBeforeTimerNotification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := pendingDeadline{t.Context(), time.Now().Add(time.Second)}
		secondRan := false
		r, err := proc.Assemble(func(s *proc.Scope) error {
			if err := s.OnDrain(func(context.Context) error {
				time.Sleep(time.Second)
				return nil
			}); err != nil {
				return err
			}
			return s.OnDrain(func(context.Context) error {
				secondRan = true
				return nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		err = r.Close(ctx)
		if !errors.Is(err, proc.ErrDrain) || !errors.Is(err, proc.ErrCleanupTimeout) || secondRan {
			t.Fatalf("Close = %v, secondRan=%t", err, secondRan)
		}
		if count := strings.Count(err.Error(), proc.ErrCleanupTimeout.Error()); count != 1 {
			t.Fatalf("ErrCleanupTimeout repeated %d times in %q", count, err.Error())
		}
	})
}
