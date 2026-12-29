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

func (l List[T, P, C]) Read(ctx context.Context, binding C, req Request, load func(context.Context, *P, int) ([]T, error)) (Page[T], error) {
	if l.DefaultSize < 1 || l.DefaultSize > l.MaxSize || l.MaxSize == math.MaxInt ||
		l.Lifetime <= 0 || !l.Codec.Valid() || l.Position == nil || load == nil {
		return Page[T]{}, cursor.ErrConfig
	}
	size := l.DefaultSize
	if req.Size != nil {
		size = *req.Size
	}
	if size < 1 || size > l.MaxSize {
		return Page[T]{}, web.StatusError(http.StatusBadRequest)
	}
	var after *P
	if req.Token != nil {
		if strings.TrimSpace(*req.Token) == "" || strings.Contains(*req.Token, ",") {
			return Page[T]{}, web.StatusError(http.StatusBadRequest)
		}
		position, err := l.Codec.Open(*req.Token, binding)
		if errors.Is(err, cursor.ErrInvalid) {
			return Page[T]{}, web.ErrInvalidCursor
		}
		if err != nil {
			return Page[T]{}, err
		}
		after = &position
	}
	rows, err := load(ctx, after, size+1)
	if err != nil {
		return Page[T]{}, err
	}
	if len(rows) <= size {
		return Page[T]{Items: rows}, nil
	}
	token, err := l.Codec.Issue(l.Position(rows[size-1]), binding, time.Now().Add(l.Lifetime))
	if err != nil {
		return Page[T]{}, err
	}
	return Page[T]{Items: rows[:size:size], NextToken: &token}, nil
}
