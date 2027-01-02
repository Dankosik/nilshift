// Package sharedread provides bounded, singleflight-coalesced shared read
// projections over an optional remote cache without coupling to storage drivers.
// It enforces per-view participant limits (held across caller cancellation until
// in-flight loads settle), shared source concurrency caps, value immutability,
// per-caller delivery authorization, and drain-aware cache write suppression.
package sharedread

import (
	"context"
	"errors"
	"sync"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	// ErrConfig reports invalid source, projection, key-collision, or cache configuration.
	ErrConfig = errors.New("invalid shared read configuration")
	// ErrUnavailable reports admission rejection (participant limit, source concurrency limit, or active drain).
	ErrUnavailable = errors.New("shared read unavailable")
	configuration  = configerr.New("sharedread")
)

// Source coordinates a shared source-concurrency semaphore and graceful drain
// across one or more View instances backed by the same underlying dependency.
// Safe for concurrent use. A nil or zero-value Source is rejected by New.
type Source struct {
	slots    chan struct{}
	stopping <-chan struct{}
	mu       sync.Mutex
	users    sync.WaitGroup
	draining bool
}

// Attach creates a Source with at most limit concurrent authoritative loads and
// registers its drain hook on life. Once life enters shutdown, optional cache
// writes stop; during drain, new View.Get admissions fail with ErrUnavailable
// while drain waits for active and detached loads to finish.
func Attach(life *proc.Scope, limit int) (*Source, error) {
	if limit <= 0 {
		return nil, errors.Join(ErrConfig, configuration.Field("Limit", configerr.OutOfRange))
	}
	if life == nil {
		return nil, errors.Join(ErrConfig, configuration.Field("Scope", configerr.Required))
	}
	s := &Source{slots: make(chan struct{}, limit), stopping: life.Stopping()}
	if err := life.OnDrain(s.drain); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Source) valid() bool {
	return s != nil && s.slots != nil
}

func (s *Source) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return false
	}
	s.users.Add(1)
	return true
}

func (s *Source) end() {
	s.users.Done()
}

func (s *Source) acquireSlot() bool {
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *Source) releaseSlot() {
	<-s.slots
}

func (s *Source) drain(context.Context) error {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
	s.users.Wait()
	return nil
}

func (s *Source) allowsCacheWrites() bool {
	select {
	case <-s.stopping:
		return false
	default:
		return true
	}
}
