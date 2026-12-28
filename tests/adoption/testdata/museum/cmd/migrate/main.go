package main

import (
	"embed"

	"example.org/museum/internal/platform/mail/migrate"
	"example.org/museum/internal/platform/postgres"
	"example.org/museum/internal/platform/postgres/migrate"
)

//go:embed *.sql
var catalog embed.FS

func main() {
	opts := mailmigrate.AppProducer("museum", migrate.Input{FS: catalog})
	opts.Checks = append(opts.Checks,
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.editors", Select: true}),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.exhibitions", Select: true}),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.titles", Select: true, Update: []string{"title", "revision"}}),
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.contacts", Select: true}),
		migrate.Check{Name: "lock_editor", SQL: migrate.RuntimeRolesSQL + `
			SELECT bool_and(has_function_privilege(login,'app.lock_editor(uuid,uuid,text,text)','EXECUTE') = (NOT worker)) FROM rights`},
	)
	migrate.WithReceiptVerification(opts).Main()
}
