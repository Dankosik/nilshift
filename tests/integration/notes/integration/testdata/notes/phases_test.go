//go:build integration

package legacy

import (
	"context"
	"encoding/json/v2"
	"slices"
	"sync"
	"testing"
	"time"
)

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

type phaseLog struct {
	mu          sync.Mutex
	cancelAfter string
	cancel      context.CancelFunc
	events      []string
}

func (l *phaseLog) Write(p []byte) (int, error) {
	var event struct {
		Phase   string `json:"phase"`
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(p, &event); err != nil {
		return 0, err
	}
	var cancel context.CancelFunc
	l.mu.Lock()
	l.events = append(l.events, event.Phase+"="+event.Outcome)
	if event.Phase == l.cancelAfter && event.Outcome == "ok" {
		cancel = l.cancel
	}
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return len(p), nil
}

func (l *phaseLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}
