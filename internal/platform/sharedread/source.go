package sharedread

import (
	"context"
	"errors"
	"sync"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	ErrConfig      = errors.New("invalid shared read configuration")
	ErrUnavailable = errors.New("shared read unavailable")
	configuration  = configerr.New("sharedread")
)

type Source struct {
	slots    chan struct{}
	stopping <-chan struct{}
	mu       sync.Mutex
	users    int
	drained  chan struct{}
}

func Attach(life *proc.Scope, limit int) (*Source, error) {
	if limit <= 0 {
		return nil, errors.Join(ErrConfig, configuration.Field("Limit", configerr.OutOfRange))
	}
	if life == nil {
		return nil, errors.Join(ErrConfig, configuration.Field("Scope", configerr.Required))
	}
	s := &Source{slots: make(chan struct{}, limit)}
	if err := life.OnDrain(s.drain); err != nil {
		return nil, err
	}
	s.stopping = life.Stopping()
	return s, nil
}

func (s *Source) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drained != nil {
		return false
	}
	s.users++
	return true
}

func (s *Source) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users--
	if s.users == 0 && s.drained != nil {
		close(s.drained)
	}
}

func (s *Source) drain(ctx context.Context) error {
	s.mu.Lock()
	s.drained = make(chan struct{})
	empty := s.users == 0
	s.mu.Unlock()
	if empty {
		return nil
	}
	select {
	case <-s.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Source) allowsCacheWrites() bool {
	select {
	case <-s.stopping:
		return false
	default:
		return true
	}
}
