// Package mailmigrate provides PostgreSQL migration options and least-privilege
// verification queries for app.mail_deliveries and River queues.
package mailmigrate

import (
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

// AppProducer returns migration options for services where the app role
// enqueues mail deliveries and the worker role processes them.
func AppProducer(owner string, base migrate.Input, extra ...migrate.Input) migrate.Options {
	opts := jobsmigrate.AppProducer(owner, base)
	opts.Extra = extra
	return opts.WithChecks(
		migrate.Check{Name: "mail.app_producer", Requires: "app", SQL: VerifyMailWithAppEnqueueSQL},
		migrate.Check{Name: "mail.schema", Requires: "worker", SQL: VerifySchemaSQL},
	)
}

// WorkerProducer returns migration options for worker-only databases where only
// the worker role both enqueues and processes mail deliveries.
func WorkerProducer(owner string, base migrate.Input) migrate.Options {
	return migrate.Options{
		Owner: owner,
		Roles: []string{"worker"},
		Base:  base,
		River: jobsmigrate.WorkerOnly(),
	}.WithChecks(
		migrate.Check{Name: "mail.worker_producer", Requires: "worker", SQL: VerifyMailWithWorkerEnqueueSQL},
		migrate.Check{Name: "mail.schema", Requires: "worker", SQL: VerifySchemaSQL},
	)
}
