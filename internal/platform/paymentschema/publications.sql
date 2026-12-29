SELECT count(*) = 3 AND bool_and(convalidated AND conenforced)
FROM pg_catalog.pg_constraint
WHERE conrelid='app.payment_publications'::regclass
  AND ((contype='p' AND conkey=ARRAY[1]::smallint[])
    OR (contype='u' AND conkey=ARRAY[2]::smallint[])
    OR (contype='f' AND conkey=ARRAY[1]::smallint[] AND confrelid='app.payment_facts'::regclass))
