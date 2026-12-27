package httpassembly

import (
	"context"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
)

func ServeManaged(ctx context.Context, server *web.Server, resources *proc.Resources, afterStop func()) (time.Time, error) {
	server.AddReadinessCheck(resources.CheckAccess)
	var shutdownDeadline time.Time
	err := server.ServeManaged(ctx, func(deadline time.Time) {
		shutdownDeadline = deadline
		resources.Stop()
		if afterStop != nil {
			afterStop()
		}
	})
	return shutdownDeadline, err
}
