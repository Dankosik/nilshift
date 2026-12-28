package pagination_test

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/cursor"
	"example.com/backend/internal/platform/pagination"
	"example.com/backend/internal/platform/web"
)

func list(t *testing.T, maxLength int) pagination.List[int, int, string] {
	t.Helper()
	codec, err := cursor.New[int, string](maxLength, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return pagination.List[int, int, string]{
		Codec: codec, DefaultSize: 2, MaxSize: 3, Lifetime: time.Minute,
		Position: func(row int) int { return row * 10 },
	}
}

func TestContinuation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pages := list(t, 512)
		rows := []int{1, 2, 3, 4, 5}
		load := func(ctx context.Context, after *int, limit int) ([]int, error) {
			if ctx != t.Context() {
				t.Fatal("lost caller context")
			}
			if after == nil {
				if limit != 3 {
					t.Fatalf("first limit %d", limit)
				}
				return rows[:limit], nil
			}
			if *after != 20 || limit != 4 {
				t.Fatalf("after %d limit %d", *after, limit)
			}
			return rows[2:], nil
		}
		first, err := pages.Read(t.Context(), "mine", pagination.Request{}, load)
		if err != nil || !slices.Equal(first.Items, []int{1, 2}) || cap(first.Items) != 2 || first.NextToken == nil {
			t.Fatalf("first page %v (cap %d), %v", first.Items, cap(first.Items), err)
		}
		req := pagination.Request{Size: new(3), Token: first.NextToken}
		last, err := pages.Read(t.Context(), "mine", req, load)
		if err != nil || !slices.Equal(last.Items, []int{3, 4, 5}) || last.NextToken != nil {
			t.Fatalf("last page %v, %v", last.Items, err)
		}
		single := pages
		single.DefaultSize, single.MaxSize = 1, 1
		one, err := single.Read(t.Context(), "mine", pagination.Request{Size: new(1)}, func(_ context.Context, after *int, limit int) ([]int, error) {
			if after != nil || limit != 2 {
				t.Fatalf("single page after %v limit %d", after, limit)
			}
			return []int{9}, nil
		})
		if err != nil || !slices.Equal(one.Items, []int{9}) || one.NextToken != nil {
			t.Fatalf("single page %v, %v", one.Items, err)
		}
		refuse := func(scope string) {
			t.Helper()
			_, err := pages.Read(t.Context(), scope, req, func(context.Context, *int, int) ([]int, error) {
				t.Fatal("read after invalid continuation")
				return nil, nil
			})
			w := httptest.NewRecorder()
			web.Error(w, err)
			if w.Code != 400 || !strings.Contains(w.Body.String(), `"code":"invalid_cursor"`) {
				t.Fatalf("unexpected cursor response %d %s", w.Code, w.Body)
			}
		}
		refuse("other")
		time.Sleep(time.Minute)
		refuse("mine")
	})
}

func TestInvalidPolicy(t *testing.T) {
	base := list(t, 512)
	noLoad := func(context.Context, *int, int) ([]int, error) {
		t.Fatal("queried with an invalid policy")
		return nil, nil
	}
	for _, policy := range []struct {
		size, max int
		lifetime  time.Duration
	}{
		{0, 3, time.Minute},
		{4, 3, time.Minute},
		{math.MaxInt, math.MaxInt, time.Minute},
		{2, 3, 0},
	} {
		pages := base
		pages.DefaultSize, pages.MaxSize, pages.Lifetime = policy.size, policy.max, policy.lifetime
		_, err := pages.Read(t.Context(), "mine", pagination.Request{}, noLoad)
		if !errors.Is(err, cursor.ErrConfig) {
			t.Fatalf("policy %+v: %v", policy, err)
		}
	}
	noCodec := base
	noCodec.Codec = nil
	noPos := base
	noPos.Position = nil
	for _, pages := range []pagination.List[int, int, string]{noCodec, noPos} {
		if _, err := pages.Read(t.Context(), "mine", pagination.Request{}, noLoad); !errors.Is(err, cursor.ErrConfig) {
			t.Fatalf("expected config error, got %v", err)
		}
	}
	if _, err := base.Read(t.Context(), "mine", pagination.Request{}, nil); !errors.Is(err, cursor.ErrConfig) {
		t.Fatalf("nil loader: %v", err)
	}
	uninit := base
	uninit.Codec = &cursor.Codec[int, string]{}
	if _, err := uninit.Read(t.Context(), "mine", pagination.Request{Token: new("tok")}, noLoad); !errors.Is(err, cursor.ErrConfig) {
		t.Fatalf("uninitialized codec open: %v", err)
	}
}

func TestPageFailures(t *testing.T) {
	pages := list(t, 512)
	for _, req := range []pagination.Request{
		{Size: new(0)}, {Size: new(-1)}, {Size: new(4)}, {Token: new("")}, {Token: new("  ")}, {Token: new("a,b")},
	} {
		_, err := pages.Read(t.Context(), "mine", req, func(context.Context, *int, int) ([]int, error) {
			t.Fatal("read after malformed request")
			return nil, nil
		})
		if !errors.Is(err, web.StatusError(http.StatusBadRequest)) {
			t.Fatalf("unexpected request error %v", err)
		}
	}
	for _, failure := range []error{context.Canceled, cursor.ErrIssue, nil} {
		page, err := list(t, 1).Read(t.Context(), "mine", pagination.Request{}, func(context.Context, *int, int) ([]int, error) {
			if failure == nil {
				return nil, nil
			}
			if errors.Is(failure, cursor.ErrIssue) {
				return []int{1, 2, 3}, nil
			}
			return []int{1}, failure
		})
		if !errors.Is(err, failure) || len(page.Items) != 0 || page.NextToken != nil {
			t.Fatalf("unexpected partial page %v, %v", page, err)
		}
	}
}
