package notes

import "github.com/jackc/pgx/v5"

const (
	projection      = "title, revision"
	projectionTypes = `pg_typeof((NULL::app.note).title) = 'text'::regtype
	AND pg_typeof((NULL::app.note).revision) = 'bigint'::regtype`
)

type Note struct {
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

func (n *Note) scan(row pgx.Row) error {
	var title *string
	var revision *int64
	if err := row.Scan(&title, &revision); err != nil {
		return err
	}
	if title == nil || revision == nil {
		return ErrNotFound
	}
	n.Title, n.Revision = *title, *revision
	return nil
}
