package display

import (
	"context"
	"errors"
	"strconv"
	"time"

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/tests/integration/notes/internal/title"
)

const readers = 8

var (
	ErrPermission = errors.New("display permission denied")
	ErrNotFound   = errors.New("display not found")
)

type Note struct {
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

type snapshot struct {
	ID int64 `json:"id"`
	Note
}

type View struct {
	*sharedread.View[int64, snapshot]
}

func (v View) Get(ctx context.Context, id int64) (Note, error) {
	stored, err := v.View.Get(ctx, id)
	return stored.Note, err
}

func DatabaseKey(id int64) []string {
	return []string{"local", "notes", "display", "v2", "1", "public", "ru", strconv.FormatInt(id, 10)}
}

func immutableKey(id int64) []string {
	return []string{"local", "notes", "display", "immutable", "v2", "1", "public", "ru", strconv.FormatInt(id, 10)}
}

func New(source *sharedread.Source, cache *valkeyview.Client, keyParts func(int64) []string, load func(context.Context, int64) (Note, error), authorize func(context.Context, int64) error) (*View, error) {
	if load == nil {
		return nil, sharedread.ErrConfig
	}
	v, err := sharedread.New(source, sharedread.Projection[int64, snapshot]{
		Name: "notes_display", Participants: readers, LoadTimeout: 450 * time.Millisecond,
		KeyParts: keyParts, AuthorizeDelivery: authorize,
		Load: func(ctx context.Context, id int64) (snapshot, error) {
			note, err := load(ctx, id)
			return snapshot{ID: id, Note: note}, err
		},
		Validate: func(id int64, n snapshot) error {
			if n.ID != id || n.Revision <= 0 || !title.Valid(n.Title) {
				return errors.New("invalid display note")
			}
			return nil
		},
	}, valkeyview.JSON[snapshot](cache, 2*time.Second))
	if err != nil {
		return nil, err
	}
	return &View{v}, nil
}

func immutable(ctx context.Context, id int64) (Note, error) {
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	if id != 1 {
		return Note{}, ErrNotFound
	}
	return Note{Title: "local", Revision: 1}, nil
}
