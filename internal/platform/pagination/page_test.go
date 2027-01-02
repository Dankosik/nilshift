package pagination_test

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/pagination"
	"example.com/backend/internal/platform/pagination/cursor"
)

func list(t *testing.T, maxLength int) pagination.List[int, int, string] {
	t.Helper()
	codec, err := cursor.New[int, string](maxLength, bytes.Repeat([]byte{1}, cursor.KeySize))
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
		type query struct{ Prefix string }
		var bindings, loads int
		bind := func(q query) string {
			bindings++
			return q.Prefix
		}
		load := func(ctx context.Context, q query, after *int, limit int) ([]int, error) {
			loads++
			if ctx != t.Context() || q.Prefix != "A" {
				t.Fatal("lost caller context or filter")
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
		read, err := pages.Reader(bind, load)
		if err != nil {
			t.Fatal(err)
		}
		pages.DefaultSize, pages.MaxSize = 1, 1
		first, err := read(t.Context(), query{"A"}, pagination.Request{})
		if err != nil || !slices.Equal(first.Items, []int{1, 2}) || cap(first.Items) != 2 || first.NextToken == nil {
			t.Fatalf("first page %v (cap %d), %v", first.Items, cap(first.Items), err)
		}
		refuse := func(q query, token string) {
			t.Helper()
			before := loads
			page, err := read(t.Context(), q, pagination.Request{Token: &token})
			if !errors.Is(err, cursor.ErrInvalid) || loads != before || page.Items != nil || page.NextToken != nil {
				t.Fatalf("want cursor.ErrInvalid without loading, got %+v, %v, loads %d", page, err, loads-before)
			}
		}
		refuse(query{"B"}, *first.NextToken)
		refuse(query{"A"}, *first.NextToken+"!")
		const v1After20 = "WzyAhjevYozI6jca3UDpqSo0MdsdgQZNYRmwJdIrgaj-dtxlmNcnhmzqoNuGrRg7Koyq4iWxY1f4lTzEZM21Rl2gbuan"
		time.Sleep(time.Minute - time.Nanosecond)
		for _, token := range []string{*first.NextToken, v1After20} {
			last, err := read(t.Context(), query{"A"}, pagination.Request{Size: new(3), Token: &token})
			if err != nil || !slices.Equal(last.Items, []int{3, 4, 5}) || last.NextToken != nil {
				t.Fatalf("last page %v, %v", last.Items, err)
			}
		}
		time.Sleep(time.Nanosecond)
		refuse(query{"A"}, *first.NextToken)
		if bindings != 6 || loads != 3 {
			t.Fatalf("bindings %d, loads %d", bindings, loads)
		}
		single, err := pages.Reader(bind, func(_ context.Context, _ query, after *int, limit int) ([]int, error) {
			if after != nil || limit != 2 {
				t.Fatalf("single page after %v limit %d", after, limit)
			}
			return []int{9}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		one, err := single(t.Context(), query{"A"}, pagination.Request{Size: new(1)})
		if err != nil || !slices.Equal(one.Items, []int{9}) || one.NextToken != nil {
			t.Fatalf("single page %v, %v", one.Items, err)
		}
	})
}

func TestInvalidPolicy(t *testing.T) {
	base := list(t, 512)
	bind := func(scope string) string { return scope }
	noLoad := func(context.Context, string, *int, int) ([]int, error) {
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
		if read, err := pages.Reader(bind, noLoad); read != nil || !errors.Is(err, cursor.ErrConfig) {
			t.Fatalf("policy %+v: %v", policy, err)
		}
	}
	noCodec := base
	noCodec.Codec = nil
	uninit := base
	uninit.Codec = &cursor.Codec[int, string]{}
	noPos := base
	noPos.Position = nil
	for _, pages := range []pagination.List[int, int, string]{noCodec, uninit, noPos} {
		if read, err := pages.Reader(bind, noLoad); read != nil || !errors.Is(err, cursor.ErrConfig) {
			t.Fatalf("expected config error, got %v", err)
		}
	}
	if read, err := base.Reader(nil, noLoad); read != nil || !errors.Is(err, cursor.ErrConfig) {
		t.Fatalf("nil binding: %v", err)
	}
	if read, err := base.Reader(bind, nil); read != nil || !errors.Is(err, cursor.ErrConfig) {
		t.Fatalf("nil loader: %v", err)
	}
}

func TestPageFailures(t *testing.T) {
	pages := list(t, 512)
	read, err := pages.Reader(func(string) string {
		t.Fatal("bound a malformed request")
		return ""
	}, func(context.Context, string, *int, int) ([]int, error) {
		t.Fatal("read after malformed request")
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range []pagination.Request{
		{Size: new(0)}, {Size: new(-1)}, {Size: new(4)}, {Token: new("")}, {Token: new("  ")}, {Token: new("a,b")},
	} {
		page, err := read(t.Context(), "mine", req)
		if !errors.Is(err, pagination.ErrRequest) || page.Items != nil || page.NextToken != nil {
			t.Fatalf("want pagination.ErrRequest without a page, got %+v, %v", page, err)
		}
	}
	for _, failure := range []error{context.Canceled, cursor.ErrIssue, nil} {
		read, err := list(t, 1).Reader(func(scope string) string { return scope }, func(context.Context, string, *int, int) ([]int, error) {
			if failure == nil {
				return nil, nil
			}
			if errors.Is(failure, cursor.ErrIssue) {
				return []int{1, 2, 3}, nil
			}
			return []int{1}, failure
		})
		if err != nil {
			t.Fatal(err)
		}
		page, err := read(t.Context(), "mine", pagination.Request{})
		if !errors.Is(err, failure) || len(page.Items) != 0 || page.NextToken != nil {
			t.Fatalf("unexpected partial page %v, %v", page, err)
		}
	}
}
