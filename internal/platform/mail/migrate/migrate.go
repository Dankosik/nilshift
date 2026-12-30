package mailmigrate

import (
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func AppProducer(owner string, base migrate.Input, extra ...migrate.Input) migrate.Options {
	opts := jobsmigrate.AppProducer(owner, base)
	opts.Extra = extra
	return opts.WithChecks(
		migrate.Check{Name: "mail.app_producer", Requires: "app", SQL: VerifyMailWithAppEnqueueSQL},
		migrate.Check{Name: "mail.schema", Requires: "worker", SQL: VerifySchemaSQL},
	)
}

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
