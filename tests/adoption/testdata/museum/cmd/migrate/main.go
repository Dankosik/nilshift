package main

import (
	"embed"
	"example.org/museum/internal/platform/mail/migrate"
	"example.org/museum/internal/platform/postgres/migrate"
)

//go:embed 00001_catalog.sql 00002_receipts.sql
var catalog embed.FS

//go:embed 00003_river.sql 00004_jobs.sql 00005_mail.sql 00006_producer.sql 00007_retain_jobs.sql
var notifications embed.FS

func main() {
	base := migrate.Input{FS: catalog, VerifySQL: migrate.RuntimeRolesSQL + `
 SELECT bool_and(scoped
  AND NOT has_table_privilege(login,attrelid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
  AND NOT has_column_privilege(login,attrelid,attnum,'INSERT,REFERENCES')
  AND has_column_privilege(login,attrelid,attnum,'SELECT') = (worker = (attrelid='app.contacts'::regclass))
  AND has_column_privilege(login,attrelid,attnum,'UPDATE') =
    (NOT worker AND attrelid='app.titles'::regclass AND attname IN ('title','revision'))
  AND has_function_privilege(login,'app.lock_editor(uuid,uuid,text,text)','EXECUTE') = (NOT worker))
 FROM rights CROSS JOIN pg_catalog.pg_attribute
 WHERE attnum>0 AND NOT attisdropped AND attrelid IN
  ('app.editors'::regclass,'app.exhibitions'::regclass,'app.titles'::regclass,'app.contacts'::regclass)`}
	migrate.WithReceiptVerification(mailmigrate.AppProducer("museum", base, migrate.Input{FS: notifications})).Main()
}
