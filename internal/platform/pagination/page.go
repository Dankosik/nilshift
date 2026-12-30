package pagination

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"

	"example.com/backend/internal/platform/cursor"
	"example.com/backend/internal/platform/web"
)

type Request struct {
	Size  *int
	Token *string
}

type Page[T any] struct {
	Items     []T
	NextToken *string
}

type List[T, P, C any] struct {
	Codec       *cursor.Codec[P, C]
	DefaultSize int
	MaxSize     int
	Lifetime    time.Duration
	Position    func(T) P
}

func (l List[T, P, C]) Reader[Q any](
	binding func(Q) C,
	load func(context.Context, Q, *P, int) ([]T, error),
) (func(context.Context, Q, Request) (Page[T], error), error) {
	if l.DefaultSize < 1 || l.DefaultSize > l.MaxSize || l.MaxSize == math.MaxInt ||
		l.Lifetime <= 0 || !l.Codec.Valid() || l.Position == nil || binding == nil || load == nil {
		return nil, cursor.ErrConfig
	}
	return func(ctx context.Context, query Q, req Request) (Page[T], error) {
		size := l.DefaultSize
		if req.Size != nil {
			size = *req.Size
		}
		if size < 1 || size > l.MaxSize {
			return Page[T]{}, web.StatusError(http.StatusBadRequest)
		}
		if req.Token != nil && (strings.TrimSpace(*req.Token) == "" || strings.Contains(*req.Token, ",")) {
			return Page[T]{}, web.StatusError(http.StatusBadRequest)
		}
		scope := binding(query)
		var after *P
		if req.Token != nil {
			position, err := l.Codec.Open(*req.Token, scope)
			if errors.Is(err, cursor.ErrInvalid) {
				return Page[T]{}, web.ErrInvalidCursor
			}
			if err != nil {
				return Page[T]{}, err
			}
			after = &position
		}
		rows, err := load(ctx, query, after, size+1)
		if err != nil {
			return Page[T]{}, err
		}
		if len(rows) <= size {
			return Page[T]{Items: rows}, nil
		}
		token, err := l.Codec.Issue(l.Position(rows[size-1]), scope, time.Now().Add(l.Lifetime))
		if err != nil {
			return Page[T]{}, err
		}
		return Page[T]{Items: rows[:size:size], NextToken: &token}, nil
	}, nil
}
