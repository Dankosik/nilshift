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
	if saved.CheckAccess(t.Context()) == nil || calls != 2 {
		t.Fatal("stopped resources admitted a check")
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

func TestBlockedStepCannotResumeShutdown(t *testing.T) {
	for _, step := range []string{"drain", "close"} {
		t.Run(step, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				var closed bool
				r, err := proc.Assemble(func(s *proc.Scope) error {
					if err := s.OnClose(func(context.Context) error { closed = true; return nil }); err != nil {
						return err
					}
					register := s.OnDrain
					if step == "close" {
						register = s.OnClose
					}
					return register(func(context.Context) error { <-release; return nil })
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err = r.Close(ctx)
				close(release)
				synctest.Wait()
				if !errors.Is(err, proc.ErrCleanupTimeout) || errors.Is(err, proc.ErrDrain) != (step == "drain") || closed {
					t.Fatalf("close=%v, closed=%t", err, closed)
				}
			})
		})
	}
}
