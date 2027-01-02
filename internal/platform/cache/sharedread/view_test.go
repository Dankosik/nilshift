package sharedread_test

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func source(t *testing.T, limit int) (*sharedread.Source, *proc.Resources) {
	t.Helper()
	var s *sharedread.Source
	r, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		s, err = sharedread.Attach(life, limit)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	return s, r
}

func projection() sharedread.Projection[int, int] {
	return sharedread.Projection[int, int]{
		Name: "postcard", Participants: 8, LoadTimeout: 450 * time.Millisecond,
		KeyParts:          func(id int) []string { return []string{strconv.Itoa(id)} },
		AuthorizeDelivery: func(context.Context, int) error { return nil },
		Validate: func(key, value int) error {
			if value != key {
				return errors.New("wrong postcard")
			}
			return nil
		},
		Load: func(_ context.Context, id int) (int, error) { return id, nil },
	}
}

func view(t *testing.T, s *sharedread.Source, p sharedread.Projection[int, int]) *sharedread.View[int, int] {
	t.Helper()
	v, err := sharedread.New(s, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func requireConfigDetail(t *testing.T, err error, field string, reason configerr.Reason) {
	t.Helper()
	want := configerr.Detail{Component: "sharedread", Field: field, Reason: string(reason)}
	detail, ok := configerr.Details(err)
	if !errors.Is(err, sharedread.ErrConfig) || !ok || detail != want {
		t.Fatalf("error = %v (detail=%v, ok=%t), want ErrConfig with %v", err, detail, ok, want)
	}
}

type result struct {
	value int
	err   error
}

func TestConfiguration(t *testing.T) {
	t.Run("uninitialized_view", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		var empty sharedread.View[int, int]
		for _, ctx := range []context.Context{t.Context(), canceled} {
			for _, uninitialized := range []*sharedread.View[int, int]{nil, &empty} {
				if value, err := uninitialized.Get(ctx, 1); !errors.Is(err, sharedread.ErrUnavailable) || value != 0 {
					t.Fatalf("uninitialized view (nil=%t, canceled=%t) = (%d, %v), want (0, ErrUnavailable)",
						uninitialized == nil, ctx.Err() != nil, value, err)
				}
			}
		}
	})

	t.Run("attach_validation", func(t *testing.T) {
		_, err := sharedread.Attach(nil, 1)
		requireConfigDetail(t, err, "Scope", configerr.Required)

		if _, err := sharedread.Attach(new(proc.Scope), 1); !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("unowned scope: %v, want proc.ErrRegistration", err)
		}

		_, err = proc.Assemble(func(life *proc.Scope) error {
			_, err := sharedread.Attach(life, 0)
			return err
		})
		requireConfigDetail(t, err, "Limit", configerr.OutOfRange)
	})

	t.Run("source_validation", func(t *testing.T) {
		for _, src := range []*sharedread.Source{new(sharedread.Source), nil} {
			v, err := sharedread.New(src, projection(), nil)
			if v != nil {
				t.Fatalf("uninitialized source (nil=%t) returned non-nil view", src == nil)
			}
			requireConfigDetail(t, err, "Source", configerr.Invalid)
		}
	})

	t.Run("projection_validation", func(t *testing.T) {
		s, _ := source(t, 1)
		for _, tc := range []struct {
			name   string
			field  string
			reason configerr.Reason
			mutate func(*sharedread.Projection[int, int])
		}{
			{"empty_name", "Name", configerr.Required, func(p *sharedread.Projection[int, int]) { p.Name = "" }},
			{"blank_name", "Name", configerr.Required, func(p *sharedread.Projection[int, int]) { p.Name = "   " }},
			{"zero_participants", "Participants", configerr.OutOfRange, func(p *sharedread.Projection[int, int]) { p.Participants = 0 }},
			{"negative_timeout", "LoadTimeout", configerr.OutOfRange, func(p *sharedread.Projection[int, int]) { p.LoadTimeout = -1 }},
			{"nil_key_parts", "KeyParts", configerr.Required, func(p *sharedread.Projection[int, int]) { p.KeyParts = nil }},
			{"nil_authorize", "AuthorizeDelivery", configerr.Required, func(p *sharedread.Projection[int, int]) { p.AuthorizeDelivery = nil }},
			{"nil_load", "Load", configerr.Required, func(p *sharedread.Projection[int, int]) { p.Load = nil }},
			{"nil_validate", "Validate", configerr.Required, func(p *sharedread.Projection[int, int]) { p.Validate = nil }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := projection()
				tc.mutate(&p)
				v, err := sharedread.New(s, p, nil)
				if v != nil {
					t.Fatal("invalid projection returned non-nil view")
				}
				requireConfigDetail(t, err, tc.field, tc.reason)
			})
		}
	})

	t.Run("immutability", func(t *testing.T) {
		s, _ := source(t, 1)
		type mutableKey struct{ Ptr *int }
		_, err := sharedread.New(s, sharedread.Projection[mutableKey, int]{
			Name: "mutable_key", Participants: 1, LoadTimeout: time.Second,
			KeyParts:          func(mutableKey) []string { return []string{"k"} },
			AuthorizeDelivery: func(context.Context, mutableKey) error { return nil },
			Load:              func(context.Context, mutableKey) (int, error) { return 1, nil },
			Validate:          func(mutableKey, int) error { return nil },
		}, nil)
		requireConfigDetail(t, err, "KeyType", configerr.Unsupported)

		type mutableValue struct{ Buffer [1][]byte }
		_, err = sharedread.New(s, sharedread.Projection[int, mutableValue]{
			Name: "mutable", Participants: 1, LoadTimeout: time.Second,
			KeyParts:          projection().KeyParts,
			AuthorizeDelivery: projection().AuthorizeDelivery,
			Load:              func(context.Context, int) (mutableValue, error) { return mutableValue{}, nil },
			Validate:          func(int, mutableValue) error { return nil },
		}, nil)
		requireConfigDetail(t, err, "ValueType", configerr.Unsupported)

		type immutableComposite struct {
			ID     [16]byte
			Active bool
			Score  float64
			Label  string
		}
		if _, err := sharedread.New(s, sharedread.Projection[immutableComposite, immutableComposite]{
			Name: "composite", Participants: 1, LoadTimeout: time.Second,
			KeyParts:          func(k immutableComposite) []string { return []string{k.Label} },
			AuthorizeDelivery: func(context.Context, immutableComposite) error { return nil },
			Load:              func(_ context.Context, k immutableComposite) (immutableComposite, error) { return k, nil },
			Validate:          func(immutableComposite, immutableComposite) error { return nil },
		}, nil); err != nil {
			t.Fatalf("valid immutable composite rejected: %v", err)
		}
	})

	t.Run("drain_closes_admission", func(t *testing.T) {
		s, r := source(t, 1)
		v := view(t, s, projection())
		if value, err := v.Get(t.Context(), 1); err != nil || value != 1 {
			t.Fatalf("valid view = (%d, %v), want (1, nil)", value, err)
		}
		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := v.Get(t.Context(), 1); !errors.Is(err, sharedread.ErrUnavailable) {
			t.Fatal("admitted a read after drain")
		}
	})
}

var errInvalidCopies = errors.New("invalid copies")

type invalidCopies struct{ sharedread.Copies[int] }

func (*invalidCopies) Check(time.Duration) error { return errInvalidCopies }

func TestCopiesConfiguration(t *testing.T) {
	s, _ := source(t, 1)
	var copies *invalidCopies
	p := projection()
	if v, err := sharedread.New(s, p, copies); v != nil || !errors.Is(err, errInvalidCopies) {
		t.Fatalf("typed nil cache: view %v, error %v", v, err)
	}
	p.LoadTimeout = 0
	if v, err := sharedread.New(s, p, copies); v != nil || !errors.Is(err, sharedread.ErrConfig) {
		t.Fatalf("invalid projection: view %v, error %v", v, err)
	}
}

type stubCopies struct {
	get func(context.Context, string, func(int) error) (int, sharedread.Lookup)
	set func(context.Context, string, int)
}

func (*stubCopies) Check(time.Duration) error { return nil }

func (c *stubCopies) Get(ctx context.Context, key string, validate func(int) error) (int, sharedread.Lookup) {
	return c.get(ctx, key, validate)
}

func (c *stubCopies) Set(ctx context.Context, key string, value int) {
	c.set(ctx, key, value)
}

type copiesHarness struct {
	view       *sharedread.View[int, int]
	resources  *proc.Resources
	loads      atomic.Int32
	writes     atomic.Int32
	lastGetKey string
	lastSetKey string
	lastSetVal int
}

type copiesCase struct {
	status        sharedread.Lookup
	cached        int
	expireGet     bool
	expireLoad    bool
	returnInvalid bool
}

func newCopiesHarness(t *testing.T, cfg copiesCase) *copiesHarness {
	t.Helper()
	s, r := source(t, 1)
	h := &copiesHarness{resources: r}
	p := projection()
	p.LoadTimeout = 100 * time.Millisecond
	p.Load = func(ctx context.Context, id int) (int, error) {
		h.loads.Add(1)
		if cfg.expireLoad {
			<-ctx.Done()
		}
		if cfg.returnInvalid {
			return id + 1, nil
		}
		return id, nil
	}
	copies := &stubCopies{
		get: func(ctx context.Context, key string, validate func(int) error) (int, sharedread.Lookup) {
			h.lastGetKey = key
			if cfg.expireGet {
				<-ctx.Done()
			}
			if cfg.status == sharedread.Hit {
				if err := validate(cfg.cached); err != nil {
					return 0, sharedread.Refill
				}
				return cfg.cached, sharedread.Hit
			}
			return 0, cfg.status
		},
		set: func(_ context.Context, key string, value int) {
			h.lastSetKey = key
			h.lastSetVal = value
			h.writes.Add(1)
		},
	}
	v, err := sharedread.New(s, p, copies)
	if err != nil {
		t.Fatal(err)
	}
	h.view = v
	return h
}

func TestCopies(t *testing.T) {
	t.Run("hit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Hit, cached: 7})
			if got, err := h.view.Get(t.Context(), 7); err != nil || got != 7 || h.lastGetKey != "7" || h.loads.Load() != 0 || h.writes.Load() != 0 {
				t.Fatalf("hit = (%d, %v), key=%q loads=%d writes=%d", got, err, h.lastGetKey, h.loads.Load(), h.writes.Load())
			}
		})
	})

	t.Run("invalid_cached_value_refills", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Hit, cached: 999})
			if got, err := h.view.Get(t.Context(), 7); err != nil || got != 7 || h.lastSetKey != "7" || h.lastSetVal != 7 || h.loads.Load() != 1 || h.writes.Load() != 1 {
				t.Fatalf("invalid hit = (%d, %v), set=(%q, %d) loads=%d writes=%d", got, err, h.lastSetKey, h.lastSetVal, h.loads.Load(), h.writes.Load())
			}
		})
	})

	t.Run("miss_refills", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Refill})
			if got, err := h.view.Get(t.Context(), 8); err != nil || got != 8 || h.lastSetKey != "8" || h.lastSetVal != 8 || h.loads.Load() != 1 || h.writes.Load() != 1 {
				t.Fatalf("refill = (%d, %v), set=(%q, %d) loads=%d writes=%d", got, err, h.lastSetKey, h.lastSetVal, h.loads.Load(), h.writes.Load())
			}
		})
	})

	t.Run("invalid_source_not_cached", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Refill, returnInvalid: true})
			if got, err := h.view.Get(t.Context(), 13); err == nil || got != 0 || h.loads.Load() != 1 || h.writes.Load() != 0 {
				t.Fatalf("invalid source load = (%d, %v), loads=%d writes=%d", got, err, h.loads.Load(), h.writes.Load())
			}
		})
	})

	t.Run("non_refill_statuses_skip_write", func(t *testing.T) {
		for _, status := range []sharedread.Lookup{sharedread.Bypass, sharedread.Lookup(99)} {
			synctest.Test(t, func(t *testing.T) {
				h := newCopiesHarness(t, copiesCase{status: status})
				if got, err := h.view.Get(t.Context(), 9); err != nil || got != 9 || h.loads.Load() != 1 || h.writes.Load() != 0 {
					t.Fatalf("lookup %d = (%d, %v), loads=%d writes=%d", status, got, err, h.loads.Load(), h.writes.Load())
				}
			})
		}
	})

	t.Run("expired_get_skips_source", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Refill, expireGet: true})
			if got, err := h.view.Get(t.Context(), 10); !errors.Is(err, context.DeadlineExceeded) || got != 0 || h.loads.Load() != 0 || h.writes.Load() != 0 {
				t.Fatalf("expired get = (%d, %v), loads=%d writes=%d", got, err, h.loads.Load(), h.writes.Load())
			}
		})
	})

	t.Run("expired_load_skips_write", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Refill, expireLoad: true})
			if got, err := h.view.Get(t.Context(), 11); err != nil || got != 11 || h.writes.Load() != 0 {
				t.Fatalf("expired load = (%d, %v), writes=%d", got, err, h.writes.Load())
			}
		})
	})

	t.Run("stopping_skips_write", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newCopiesHarness(t, copiesCase{status: sharedread.Refill})
			h.resources.Stop()
			if got, err := h.view.Get(t.Context(), 12); err != nil || got != 12 || h.writes.Load() != 0 {
				t.Fatalf("stopping = (%d, %v), writes=%d", got, err, h.writes.Load())
			}
		})
	})
}

func read(ctx context.Context, v *sharedread.View[int, int], key int) <-chan result {
	done := make(chan result, 1)
	go func() { value, err := v.Get(ctx, key); done <- result{value, err} }()
	return done
}

func TestAdmissionAfterCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		s, _ := source(t, 1)
		p := projection()
		var calls atomic.Int32
		var release chan struct{}
		p.Load = func(ctx context.Context, key int) (int, error) {
			calls.Add(1)
			select {
			case <-release:
				return key, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		v := view(t, s, p)
		for round := range 2 {
			release = make(chan struct{})
			leader, cancel := context.WithCancel(t.Context())
			early := read(leader, v, 11)
			synctest.Wait()
			cancel()
			if got := <-early; got != (result{0, context.Canceled}) {
				t.Errorf("leader returned %d, %v, want 0, canceled", got.value, got.err)
			}
			live := read(t.Context(), v, 11)
			synctest.Wait()
			for n := 3; n <= p.Participants+1; n++ {
				reader, stop := context.WithCancel(t.Context())
				done := read(reader, v, 11)
				synctest.Wait()
				stop()
				want := context.Canceled
				if n > p.Participants {
					want = sharedread.ErrUnavailable
				}
				if got := <-done; got != (result{0, want}) {
					t.Errorf("reader %d returned %d, %v, want 0, %v", n, got.value, got.err, want)
				}
			}
			close(release)
			synctest.Wait()
			if got := <-live; got != (result{11, nil}) || int(calls.Load()) != round+1 {
				t.Fatalf("live %+v, calls %d", got, calls.Load())
			}
		}
		if got := displayCounts(t, oteltest.CollectMetrics(t, reader))["view_rejected"]; got != 2 {
			t.Fatalf("view_rejected count = %d, want 2", got)
		}
	})
}

func TestKeyComponents(t *testing.T) {
	if got := sharedread.Key("local", "notes", "display", "v2", "1", "public", "ru", "42"); got != "local:notes:display:v2:1:public:ru:42" {
		t.Fatalf("changed deployed key %q", got)
	}
	seen := map[string]bool{}
	for _, parts := range [][]string{{"a:b", "c"}, {"a", "b:c"}, {"a%3Ab", "c"}, {"a b", "c"}, {"a+b", "c"}, {"a", "", "b", "c"}, {"a", "b", "c"}} {
		key := sharedread.Key(parts...)
		if key == "" || seen[key] {
			t.Fatalf("ambiguous key for %q: %q", parts, key)
		}
		seen[key] = true
	}
}

func TestIndependentKeyParts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := source(t, 2)
		p := projection()
		p.Participants = 2
		p.KeyParts = func(id int) []string {
			switch id {
			case 1:
				return []string{"a:b", "c"}
			case 2:
				return []string{"a", "b:c"}
			default:
				return nil
			}
		}
		release := make(chan struct{})
		var calls atomic.Int32
		p.Load = func(_ context.Context, id int) (int, error) {
			calls.Add(1)
			<-release
			return id, nil
		}
		v := view(t, s, p)
		a := read(t.Context(), v, 1)
		synctest.Wait()
		b := read(t.Context(), v, 2)
		synctest.Wait()
		started := calls.Load()
		close(release)
		if x, y := <-a, <-b; x != (result{1, nil}) || y != (result{2, nil}) || started != 2 {
			t.Fatalf("readers %+v %+v, concurrent loads %d", x, y, started)
		}
		if got, err := v.Get(t.Context(), 3); !errors.Is(err, sharedread.ErrConfig) || got != 0 || calls.Load() != 2 {
			t.Fatalf("empty key: %d, %v, loads %d", got, err, calls.Load())
		}
	})
}

func TestCollidingKeys(t *testing.T) {
	for _, missing := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s, _ := source(t, 1)
			p := projection()
			p.KeyParts = func(int) []string { return []string{"42"} }
			denied := errors.New("access denied")
			p.AuthorizeDelivery = func(_ context.Context, id int) error {
				if id == 3 {
					return denied
				}
				return nil
			}
			release := make(chan struct{})
			var loadErr error
			want := result{value: 1}
			if missing {
				loadErr = errors.New("missing")
				want = result{err: loadErr}
			}
			p.Load = func(_ context.Context, id int) (int, error) {
				<-release
				return id, loadErr
			}
			v := view(t, s, p)
			first := read(t.Context(), v, 1)
			synctest.Wait()
			other := read(t.Context(), v, 2)
			forbidden := read(t.Context(), v, 3)
			synctest.Wait()
			close(release)
			if got := <-first; got != want {
				t.Fatalf("first reader: %+v, want %+v", got, want)
			}
			if got := <-other; got.value != 0 || !errors.Is(got.err, sharedread.ErrConfig) {
				t.Fatalf("different key received %+v", got)
			}
			if got := <-forbidden; got != (result{err: denied}) {
				t.Fatalf("unauthorized reader received %+v", got)
			}
		})
	}
}

func TestTwoViewsOneSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := source(t, 2)
		p := projection()
		release := make(chan struct{})
		var calls atomic.Int32
		p.Load = func(_ context.Context, key int) (int, error) { calls.Add(1); <-release; return key, nil }
		first := view(t, s, p)
		p.Name = "schedule"
		second := view(t, s, p)
		p.Name = "map"
		third := view(t, s, p)
		a, b := read(t.Context(), first, 1), read(t.Context(), second, 2)
		synctest.Wait()
		got, err := third.Get(t.Context(), 1)
		close(release)
		if !errors.Is(err, sharedread.ErrUnavailable) || got != 0 || calls.Load() != 2 {
			t.Fatalf("saturated: %v %v, loads %d", got, err, calls.Load())
		}
		if x, y := <-a, <-b; x != (result{1, nil}) || y != (result{2, nil}) {
			t.Fatalf("loads: %+v %+v", x, y)
		}
		if got, err := third.Get(t.Context(), 1); err != nil || got != 1 || calls.Load() != 3 {
			t.Fatal("source did not recover")
		}
	})
}

func TestDelivery(t *testing.T) {
	for _, test := range []string{"revoked", "missing", "cancel", "panic", "invalid"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				metricsReader := oteltest.RecordMetrics(t)
				logs := oteltest.CaptureLogs(t)
				s, _ := source(t, 1)
				p := projection()
				denied, missing := errors.New("access denied"), errors.New("not found")
				release := make(chan struct{})
				var calls atomic.Int32
				type identity struct{}
				ctx, cancel := context.WithCancel(context.WithValue(t.Context(), identity{}, true))
				defer cancel()
				var revoked atomic.Bool
				p.AuthorizeDelivery = func(ctx context.Context, _ int) error {
					if ctx.Value(identity{}) != nil && revoked.Load() {
						if test == "cancel" {
							cancel()
							return nil
						}
						return denied
					}
					return nil
				}
				p.Load = func(ctx context.Context, key int) (int, error) {
					if ctx.Value(identity{}) != nil {
						t.Error("leader identity retained")
					}
					if calls.Add(1) > 1 {
						return key, nil
					}
					<-release
					switch test {
					case "missing":
						return 0, missing
					case "panic":
						panic("private-panic")
					case "invalid":
						return 0, nil
					default:
						return key, nil
					}
				}
				v := view(t, s, p)
				reader := read(ctx, v, 1)
				synctest.Wait()
				other := read(t.Context(), v, 1)
				synctest.Wait()
				revoked.Store(test != "panic" && test != "invalid")
				close(release)
				a, b := <-reader, <-other
				if calls.Load() != 1 || a.value != 0 || a.err == nil {
					t.Fatalf("reader %+v, calls %d", a, calls.Load())
				}
				switch test {
				case "cancel":
					if !errors.Is(a.err, context.Canceled) || b != (result{1, nil}) {
						t.Fatal(a, b)
					}
					if got := displayCounts(t, oteltest.CollectMetrics(t, metricsReader))["canceled"]; got != 1 {
						t.Fatalf("canceled count = %d, want 1", got)
					}
				case "missing":
					if !errors.Is(a.err, denied) || b != (result{0, missing}) {
						t.Fatal(a, b)
					}
				case "revoked":
					if !errors.Is(a.err, denied) || b != (result{1, nil}) {
						t.Fatal(a, b)
					}
				case "panic", "invalid":
					if b.err == nil || b.value != 0 {
						t.Fatal("bad result exposed")
					}
					if test == "panic" && (!strings.Contains(logs.String(), "panic") || strings.Contains(logs.String(), "private-")) {
						t.Fatal("missing redacted panic diagnostic")
					}
				}
				if got, err := v.Get(t.Context(), 1); err != nil || got != 1 {
					t.Fatal("failed to reuse after rejection")
				}
			})
		})
	}
}

func TestCanceledSubscribers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		s, _ := source(t, 1)
		p := projection()
		p.Load = func(ctx context.Context, id int) (int, error) {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != 450*time.Millisecond {
				t.Error("unbounded source")
			}
			<-ctx.Done()
			return 0, ctx.Err()
		}
		v := view(t, s, p)
		ctx, cancel := context.WithCancel(t.Context())
		a, b := read(ctx, v, 1), read(ctx, v, 1)
		synctest.Wait()
		cancel()
		if !errors.Is((<-a).err, context.Canceled) || !errors.Is((<-b).err, context.Canceled) {
			t.Fatal("expected canceled readers")
		}
		if _, err := v.Get(t.Context(), 2); !errors.Is(err, sharedread.ErrUnavailable) {
			t.Fatal("abandoned load released its source slot early")
		}
		time.Sleep(400 * time.Millisecond)
		before := time.Now()
		if _, err := v.Get(t.Context(), 1); !errors.Is(err, context.DeadlineExceeded) || time.Since(before) != 50*time.Millisecond {
			t.Fatal("late caller did not join abandoned load")
		}
		synctest.Wait()
		finished := oteltest.CollectMetrics(t, reader)
		if !maps.Equal(displayCounts(t, finished), map[string]int64{"reader": 4, "source": 1, "canceled": 2, "source_rejected": 1}) {
			t.Errorf("unexpected events %v", displayCounts(t, finished))
		}
		if _, err := v.Get(t.Context(), 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("source slot was not reusable after completion")
		}
	})
}

func displayCounts(t *testing.T, metrics map[string]metricdata.Metrics) map[string]int64 {
	t.Helper()
	events := map[string]int64{}
	for _, point := range oteltest.IntSumPoints(t, metrics, "shared_read_events_total") {
		event, _ := point.Attributes.Value("view.event")
		events[event.AsString()] = point.Value
	}
	return events
}
