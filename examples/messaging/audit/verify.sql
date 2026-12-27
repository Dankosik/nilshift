SELECT has_table_privilege('audit_worker', 'app.audit_entry', 'SELECT')
AND has_table_privilege('audit_worker', 'app.audit_entry', 'INSERT')
AND NOT has_table_privilege('audit_worker', 'app.audit_entry', 'UPDATE,DELETE,TRUNCATE');
