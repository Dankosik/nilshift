// Package pagination builds scope-bound cursor-paginated list readers on top
// of pagination/cursor using the size+1 lookahead pattern.
package pagination

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"example.com/backend/internal/platform/pagination/cursor"
)

// ErrRequest reports an out-of-range page size or syntactically invalid cursor token.
var ErrRequest = errors.New("invalid page request")

// Request specifies optional caller page size and continuation token parameters.
type Request struct {
	// Size overrides List.DefaultSize when non-nil; must be in [1, List.MaxSize].
	Size *int
	// Token continues after the previous page when non-nil; blank or comma-containing values fail with ErrRequest.
	Token *string
}

// Page holds one page of items and an optional opaque continuation token.
type Page[T any] struct {
	// Items contains at most the requested page size elements (clipped with full slice expression to prevent aliasing).
	Items []T
	// NextToken is non-nil only when the loader returned more rows than the requested page size.
	NextToken *string
}

// List configures cursor-based pagination for items of type T positioned by P
// and bound to scope C.
type List[T, P, C any] struct {
	// Codec seals and opens cursors bound to C.
	Codec *cursor.Codec[P, C]
	// DefaultSize is used when Request.Size is nil; must satisfy 1 <= DefaultSize <= MaxSize.
	DefaultSize int
	// MaxSize caps Request.Size; must be less than math.MaxInt so size+1 cannot overflow.
	MaxSize int
	// Lifetime sets the expiration window for each issued NextToken.
	Lifetime time.Duration
	// Position extracts the cursor position P from the last delivered item on a page.
	Position func(T) P
}

func (l List[T, P, C]) valid() bool {
	return l.DefaultSize >= 1 &&
		l.DefaultSize <= l.MaxSize &&
		l.MaxSize < math.MaxInt &&
		l.Lifetime > 0 &&
		l.Codec.Valid() &&
		l.Position != nil
}

func (l List[T, P, C]) validateRequest(req Request) (int, error) {
	size := l.DefaultSize
	if req.Size != nil {
		size = *req.Size
	}
	if size < 1 || size > l.MaxSize {
		return 0, ErrRequest
	}
	if req.Token != nil && (strings.TrimSpace(*req.Token) == "" || strings.Contains(*req.Token, ",")) {
		return 0, ErrRequest
	}
	return size, nil
}

// Reader validates l and returns a paginated reader function. For each call,
// it validates req, opens req.Token (if set) against binding(query), invokes
// load(ctx, query, after, size+1), and issues NextToken from the size-th item
// only when load returns more than size rows.
func (l List[T, P, C]) Reader[Q any](
	binding func(Q) C,
	load func(context.Context, Q, *P, int) ([]T, error),
) (func(context.Context, Q, Request) (Page[T], error), error) {
	if !l.valid() || binding == nil || load == nil {
		return nil, cursor.ErrConfig
	}
	return func(ctx context.Context, query Q, req Request) (Page[T], error) {
		size, err := l.validateRequest(req)
		if err != nil {
			return Page[T]{}, err
		}
		scope := binding(query)
		var after *P
		if req.Token != nil {
			position, err := l.Codec.Open(*req.Token, scope)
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
