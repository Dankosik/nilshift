package notes

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestDisplayAdmissionAfterCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		view := NewPreview(Notes{SpaceID: 1}, nil)
		allow := func() bool { return true }
		want := Note{Title: "shared", Revision: 7}
		for range 2 {
			release := make(chan struct{})
			view.load = func(context.Context, int64) (Note, error) {
				<-release
				return want, nil
			}
			live := make(chan Note, 1)
			go func() {
				got, err := view.Show(t.Context(), 11, allow)
				if err != nil {
					t.Errorf("live reader: %v", err)
				}
				live <- got
			}()
			synctest.Wait()
			for i := range 10 {
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() {
					_, err := view.Show(ctx, 11, allow)
					done <- err
				}()
				synctest.Wait()
				cancel()
				expected := context.Canceled
				if i >= 7 {
					expected = ErrUnavailable
				}
				if err := <-done; !errors.Is(err, expected) {
					t.Errorf("reader %d: %v, want %v", i+2, err, expected)
				}
			}
			if got := len(view.participantSlots); got != 8 {
				t.Errorf("held %d slots, want one live and seven canceled readers", got)
			}
			close(release)
			synctest.Wait()
			if got := len(view.participantSlots); got != 0 {
				t.Errorf("held %d display slots after delivery", got)
			}
			if got := <-live; got != want {
				t.Fatalf("live reader received %+v, want %+v", got, want)
			}
		}
	})
}
