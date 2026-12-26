package postgres

const WritableSQL = `(NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean)`
