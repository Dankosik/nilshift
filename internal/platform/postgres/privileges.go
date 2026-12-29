package postgres

const OwnedTableSQL = `c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
    AND c.relowner = (current_database() || '_migrator')::regrole`

const RestrictedTableSQL = OwnedTableSQL + `
    AND NOT EXISTS (SELECT FROM aclexplode(c.relacl)
        WHERE grantee <> c.relowner AND (is_grantable OR NOT EXISTS (SELECT FROM rights WHERE login = grantee)))
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a, aclexplode(a.attacl)
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            AND (is_grantable OR NOT EXISTS (SELECT FROM rights WHERE login = grantee)))`
