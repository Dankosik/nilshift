package mailmigrate

import (
	"slices"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func AppProducer(owner string, base migrate.Input, extra ...migrate.Input) migrate.Options {
	opts := jobsmigrate.AppProducer(owner, base)
	opts.Extra = slices.Clone(extra)
	opts.Checks = append(opts.Checks,
		migrate.Check{Name: "mail.app_producer", Requires: "app", SQL: VerifyMailWithAppEnqueueSQL},
		migrate.Check{Name: "mail.schema", Requires: "worker", SQL: VerifySchemaSQL})
	return opts
}

func WorkerProducer(owner string, base migrate.Input) migrate.Options {
	return migrate.Options{
		Owner: owner,
		Roles: []string{"worker"},
		Base:  base,
		River: jobsmigrate.Apply,
		Checks: []migrate.Check{
			{Name: "river.worker", Requires: "worker", SQL: jobsmigrate.VerifyWorkerOnlySQL},
			{Name: "mail.worker_producer", Requires: "worker", SQL: VerifyMailWithWorkerEnqueueSQL},
			{Name: "mail.schema", Requires: "worker", SQL: VerifySchemaSQL},
		},
	}
}
