package tablecheck

import "slices"

const WritableColumnSQL = `attgenerated = '' AND attidentity <> 'a'`

const InsertColumnsSQL = `SELECT
    count(*) FILTER (WHERE attname::text = ANY($2::text[]) AND ` + WritableColumnSQL + `) = cardinality($2::text[])
    AND bool_and(attname::text = ANY($2::text[]) OR NOT attnotnull OR atthasdef OR attidentity <> '')
FROM pg_catalog.pg_attribute
WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped`

func ValidInsertColumns(table string, columns []string) bool {
	if !ValidNames(table) || !ValidNames(columns...) {
		return false
	}
	for i, column := range columns {
		if slices.Contains(columns[:i], column) {
			return false
		}
	}
	return true
}
