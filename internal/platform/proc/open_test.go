package proc_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/proc"
)

func TestOpenRejectsInvalidStartupBeforeBuild(t *testing.T) {
	active, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	canceled, stop := context.WithCancel(active)
	stop()
	expired, finish := context.WithTimeout(t.Context(), 0)
	defer finish()
	build := func(context.Context, *proc.Scope) (int, error) {
		t.Fatal("started building without a usable budget")
		return 1, nil
	}
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		cleanup time.Duration
		want    error
	}{
		{"missing context", nil, time.Second, proc.ErrAssembly},
		{"unbounded", t.Context(), time.Second, proc.ErrAssembly},
		{"canceled", canceled, time.Second, context.Canceled},
		{"expired", expired, time.Second, context.DeadlineExceeded},
		{"no cleanup", active, 0, proc.ErrAssembly},
		{"negative cleanup", active, -time.Second, proc.ErrAssembly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, resources, err := proc.Open(tc.ctx, tc.cleanup, build)
			if value != 0 || resources != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Open = %d, %v, %v", value, resources, err)
			}
		})
	}
	if _, resources, err := proc.Open[int](active, time.Second, nil); resources != nil || !errors.Is(err, proc.ErrAssembly) {
		t.Fatalf("missing builder returned %v, %v", resources, err)
	}
}

func TestOpenHandsOffOnlyAfterAccess(t *testing.T) {
	startup, cancel := context.WithTimeout(t.Context(), time.Second)
	var events []string
	value, resources, err := proc.Open(startup, time.Second, func(ctx context.Context, life *proc.Scope) (int, error) {
		if ctx != startup {
			t.Error("builder lost the startup context")
		}
		if err := life.OwnClose(func() { events = append(events, "close") }); err != nil {
			return 0, err
		}
		return 17, life.Require(func(probe context.Context) error {
			if len(events) == 0 && probe != startup {
				t.Error("startup access lost the startup context")
			}
			events = append(events, "access")
			return probe.Err()
		})
	})
	cancel()
	if err != nil || value != 17 || resources == nil || !slices.Equal(events, []string{"access"}) {
		t.Fatalf("Open = %d, %v, %v, events = %v", value, resources, err, events)
	}
	if err := resources.CheckAccess(t.Context()); err != nil {
		t.Fatal(err)
	}
	resources.Stop()
	if err := resources.CheckAccess(t.Context()); !errors.Is(err, context.Canceled) {
		t.Fatalf("readiness after stop = %v", err)
	}
	if err := resources.Close(t.Context()); err != nil || !slices.Equal(events, []string{"access", "access", "close"}) {
		t.Fatalf("close = %v, events = %v", err, events)
	}
}

func TestOpenUnwindsPartialService(t *testing.T) {
	refused := errors.New("access refused")
	refuse := func(context.Context) error { return refused }
	crash := func(context.Context) error { panic("private") }
	for _, tc := range []struct {
		name  string
		build bool
		fail  func(context.Context) error
		want  error
	}{
		{"build error", true, refuse, refused},
		{"build panic", true, crash, proc.ErrAssembly},
		{"check error", false, refuse, refused},
		{"check panic", false, crash, proc.ErrAssembly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			startup, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var events []string
			service, resources, err := proc.Open(startup, time.Second, func(ctx context.Context, life *proc.Scope) (string, error) {
				for _, name := range []string{"client", "producer"} {
					if err := life.OwnClose(func() { events = append(events, name) }); err != nil {
						return "", err
					}
				}
				if err := life.OnDrain(func(context.Context) error {
					<-life.Stopping()
					events = append(events, "drain")
					return nil
				}); err != nil {
					return "", err
				}
				if tc.build {
					return "candidate", tc.fail(ctx)
				}
				return "candidate", life.Require(tc.fail)
			})
			if service != "" || resources != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Open = %q, %v, %v", service, resources, err)
			}
			if !slices.Equal(events, []string{"drain", "producer", "client"}) {
				t.Fatalf("shutdown order = %v", events)
			}
		})
	}
}

func TestOpenKeepsStartupAndCleanupFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		startup, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		build, release := errors.New("invalid schema"), errors.New("close failed")
		service, resources, err := proc.Open(startup, 2*time.Second, func(ctx context.Context, life *proc.Scope) (int, error) {
			if err := life.OnClose(func(cleanup context.Context) error {
				if end, ok := cleanup.Deadline(); !ok || time.Until(end) != 2*time.Second {
					t.Errorf("cleanup deadline = %v", end)
				}
				return release
			}); err != nil {
				return 0, err
			}
			<-ctx.Done()
			return 42, build
		})
		failure, ok := errors.AsType[*proc.StartupError](err)
		if service != 0 || resources != nil || !ok || !errors.Is(failure.Primary, build) ||
			!errors.Is(failure.Primary, context.DeadlineExceeded) || !errors.Is(failure.Cleanup, release) {
			t.Fatalf("partial startup = %d, %v, %#v", service, resources, err)
		}
	})
}

func TestOpenStopsWithoutReleasingOnUnconfirmedChildDrain(t *testing.T) {
	startup, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var stopping <-chan struct{}
	closed := false
	failure := errors.Join(proc.ErrDrain, errors.New("child still running"))
	value, resources, err := proc.Open(startup, time.Second, func(_ context.Context, life *proc.Scope) (int, error) {
		stopping = life.Stopping()
		if err := life.OwnClose(func() { closed = true }); err != nil {
			return 0, err
		}
		return 1, life.Require(func(context.Context) error { return failure })
	})
	if value != 0 || resources != nil || !errors.Is(err, failure) || closed {
		t.Fatalf("Open = %d, %v, %v, closed = %t", value, resources, err, closed)
	}
	select {
	case <-stopping:
	default:
		t.Fatal("dependent users missed the stop signal")
	}
}
