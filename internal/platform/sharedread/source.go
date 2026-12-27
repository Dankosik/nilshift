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
	users    sync.WaitGroup
	draining bool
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
	if s.draining {
		return false
	}
	s.users.Add(1)
	return true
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
