package proc

import (
	"context"
	"time"
)

func Open[T any](startup context.Context, cleanupTimeout time.Duration, build func(context.Context, *Scope) (T, error)) (T, *Resources, error) {
	var zero, service T
	if startup == nil || build == nil || cleanupTimeout <= 0 {
		return zero, nil, ErrAssembly
	}
	if err := startup.Err(); err != nil {
		return zero, nil, err
	}
	if _, ok := startup.Deadline(); !ok {
		return zero, nil, ErrAssembly
	}
	resources, err := Assemble(func(life *Scope) error {
		var err error
		service, err = build(startup, life)
		return err
	})
	if err == nil {
		err = resources.CheckStartupAccess(startup)
	}
	if err = CheckStartup(startup, err); err == nil {
		return service, resources, nil
	}
	if !CanReleaseDependencies(err, nil) {
		resources.Stop()
		return zero, nil, err
	}
	cleanup, cancel := CleanupContext(startup, time.Time{}, cleanupTimeout)
	defer cancel()
	return zero, nil, StartupResult(err, resources.Close(cleanup))
}
