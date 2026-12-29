package valkeyview_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/sharedread"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/valkeyview"
)

type cacheHook struct {
	mu         sync.Mutex
	values     map[string]string
	cmds       []string
	getErr     error
	onGetCtx   func(context.Context) error
	onWriteCtx func(context.Context)
	lastTTL    time.Duration
	setCalls   atomic.Int32
}

func (*cacheHook) DialHook(goredis.DialHook) goredis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected network dial in unit test")
	}
}

func (*cacheHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (h *cacheHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if cmd.Name() == "ping" {
			return next(ctx, cmd)
		}
		h.mu.Lock()
		onGetCtx := h.onGetCtx
		h.mu.Unlock()
		if c, ok := cmd.(*goredis.StringCmd); ok && onGetCtx != nil {
			err := onGetCtx(ctx)
			c.SetErr(err)
			return err
		}
		if cmd.Name() == "set" && h.onWriteCtx != nil {
			h.onWriteCtx(ctx)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		h.cmds = append(h.cmds, cmd.Name())
		switch c := cmd.(type) {
		case *goredis.StringCmd:
			if h.getErr != nil {
				c.SetErr(h.getErr)
				return h.getErr
			}
			key, _ := c.Args()[1].(string)
			val, ok := h.values[key]
			if !ok {
				c.SetErr(goredis.Nil)
				return goredis.Nil
			}
			c.SetVal(val)
			return nil
		case *goredis.StatusCmd:
			h.setCalls.Add(1)
			key, _ := c.Args()[1].(string)
			switch v := c.Args()[2].(type) {
			case []byte:
				h.values[key] = string(v)
			case string:
				h.values[key] = v
			}
			if len(c.Args()) >= 5 {
				unit, _ := c.Args()[3].(string)
				if n, ok := c.Args()[4].(int64); ok {
					switch unit {
					case "ex":
						h.lastTTL = time.Duration(n) * time.Second
					case "px":
						h.lastTTL = time.Duration(n) * time.Millisecond
					}
				}
			}
			c.SetVal("OK")
			return nil
		default:
			err := errors.New("unexpected command")
			cmd.SetErr(err)
			return err
		}
	}
}

func (h *cacheHook) takeCmds() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.cmds
	h.cmds = nil
	return out
}

type card struct {
	ID    int    `json:"id"`
	Title string `json:"title"`
}

type fixture struct {
	source    *sharedread.Source
	client    *valkeyview.Client
	hook      *cacheHook
	resources *proc.Resources
}

func setup(t *testing.T) fixture {
	t.Helper()
	var f fixture
	r, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		f.source, err = sharedread.Attach(life, 1)
		if err != nil {
			return err
		}
		f.client, err = valkeyview.Attach(life, config(t))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	f.resources = r
	f.hook = &cacheHook{values: map[string]string{}}
	f.client.Raw().AddHook(f.hook)
	t.Cleanup(func() {
		if err := r.Close(context.WithoutCancel(t.Context())); err != nil && !errors.Is(err, proc.ErrDrain) {
			t.Error(err)
		}
	})
	return f
}

func projection() sharedread.Projection[int, card] {
	return sharedread.Projection[int, card]{
		Name: "cards", Participants: 2, LoadTimeout: 450 * time.Millisecond, SharedKey: strconv.Itoa,
		Load: func(_ context.Context, id int) (card, error) { return card{id, "local"}, nil },
		Validate: func(id int, c card) error {
			if c.ID != id || c.Title == "" {
				return errors.New("bad card")
			}
			return nil
		},
		AuthorizeDelivery: func(context.Context, int) error { return nil },
	}
}

func (f fixture) view(t *testing.T, p sharedread.Projection[int, card]) *sharedread.View[int, card] {
	t.Helper()
	v, err := sharedread.New(f.source, p, valkeyview.JSON[card](f.client, 2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestSharedLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		p := projection()
		var gets, loads atomic.Int32
		release := make(chan struct{})
		f.hook.onGetCtx = func(context.Context) error {
			gets.Add(1)
			<-release
			return goredis.Nil
		}
		p.Load = func(_ context.Context, id int) (card, error) {
			loads.Add(1)
			return card{id, "shared"}, nil
		}
		v := f.view(t, p)
		first, cancel := context.WithCancel(t.Context())
		left := make(chan error, 1)
		go func() { _, err := v.Get(first, 42); left <- err }()
		synctest.Wait()
		done := make(chan card, 1)
		go func() {
			c, err := v.Get(t.Context(), 42)
			if err != nil {
				t.Error(err)
			}
			done <- c
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-left:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("canceled reader: %v", err)
			}
		default:
			t.Error("canceled reader stuck in GET")
		}
		close(release)
		if got := <-done; got != (card{42, "shared"}) || gets.Load() != 1 || loads.Load() != 1 || f.hook.setCalls.Load() != 1 {
			t.Errorf("got %+v after %d GET, %d loads, %d SET", got, gets.Load(), loads.Load(), f.hook.setCalls.Load())
		}
	})
}

func TestCacheAside(t *testing.T) {
	f := setup(t)
	h := f.hook
	p := projection()
	var loads atomic.Int32
	p.Load = func(_ context.Context, id int) (card, error) {
		loads.Add(1)
		return card{id, "draft"}, nil
	}
	denied := errors.New("permission denied")
	grants := 1
	p.AuthorizeDelivery = func(context.Context, int) error {
		if grants == 0 {
			return denied
		}
		grants--
		return nil
	}
	v := f.view(t, p)
	want := card{42, "draft"}
	require := func(ctx context.Context, want card, target error, commands ...string) {
		t.Helper()
		got, err := v.Get(ctx, 42)
		if steps := h.takeCmds(); got != want || !errors.Is(err, target) || !slices.Equal(steps, commands) {
			t.Fatalf("got %+v (%v), commands %v, want %+v (%v), %v", got, err, steps, want, target, commands)
		}
	}
	require(t.Context(), want, nil, "get", "set")
	if h.lastTTL != 2*time.Second {
		t.Fatalf("ttl %v", h.lastTTL)
	}
	require(t.Context(), card{}, denied, "get")
	grants = 100
	require(t.Context(), want, nil, "get")
	if loads.Load() != 1 {
		t.Fatal("warm reads accessed source")
	}
	for _, bad := range []string{"", "corrupt", `{"id":42,"title":"other","extra":1}`, `{"id":99,"title":"other"}`, `{"id":42,"title":""}`} {
		h.values["42"] = bad
		require(t.Context(), want, nil, "get", "set")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require(canceled, card{}, context.Canceled)
	f.resources.Stop()
	require(t.Context(), want, nil, "get")
	delete(h.values, "42")
	require(t.Context(), want, nil, "get")
}

type brokenCodec int

func (*brokenCodec) UnmarshalJSON([]byte) error  { panic("private-decoder") }
func (brokenCodec) MarshalJSON() ([]byte, error) { panic("private-encoder") }

func TestCodecFailures(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	f := setup(t)
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))
	v, err := sharedread.New(f.source, sharedread.Projection[int, brokenCodec]{
		Name: "prices", Participants: 1, LoadTimeout: time.Second, SharedKey: strconv.Itoa, AuthorizeDelivery: projection().AuthorizeDelivery,
		Load:     func(_ context.Context, id int) (brokenCodec, error) { return brokenCodec(id), nil },
		Validate: func(int, brokenCodec) error { return nil },
	}, valkeyview.JSON[brokenCodec](f.client, time.Second))
	if err != nil {
		t.Fatal(err)
	}
	f.hook.values["1"] = "123"
	for _, id := range []int{1, 2} {
		if got, err := v.Get(t.Context(), id); err != nil || got != brokenCodec(id) {
			t.Fatal("codec panic lost the source value")
		}
	}
	valkeyview.JSON[time.Duration](f.client, time.Second).Set(t.Context(), "3", time.Minute)
	if strings.Contains(logs.String(), "private-") || strings.Count(logs.String(), `"cause":"codec"`) != 3 || f.hook.setCalls.Load() != 0 {
		t.Fatal("expected redacted diagnostics and no write")
	}
	points := oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "valkey_command_duration_seconds")
	var gets, sets uint64
	for _, point := range points {
		cmd, _ := point.Attributes.Value("cache.command")
		switch cmd.AsString() {
		case "get":
			gets += point.Count
		case "set":
			sets += point.Count
		}
	}
	if gets != 2 || sets != 0 {
		t.Fatalf("recorded %d GETs and %d SETs for two reads and no writes", gets, sets)
	}
}

func TestLookupLeavesTimeForSource(t *testing.T) {
	f := setup(t)
	p := projection()
	want := configerr.Detail{Component: "valkeyview", Field: "Get", Reason: "conflict"}
	for _, timeout := range []time.Duration{80 * time.Millisecond, 120 * time.Millisecond} {
		p.LoadTimeout = timeout
		v, err := sharedread.New(f.source, p, valkeyview.JSON[card](f.client, time.Second))
		if detail, ok := configerr.Details(err); v != nil || !ok || detail != want || !errors.Is(err, sharedread.ErrConfig) {
			t.Fatalf("load budget %s leaves no time for source: %v", timeout, err)
		}
	}
	if _, err := sharedread.New(f.source, p, valkeyview.JSON[card](nil, 0)); err != nil {
		t.Fatal(err)
	}
	p.LoadTimeout = 121 * time.Millisecond
	if _, err := sharedread.New(f.source, p, valkeyview.JSON[card](f.client, time.Second)); err != nil {
		t.Fatalf("load budget above lookup timeout rejected: %v", err)
	}
}

func TestCommandDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		p := projection()
		var remaining time.Duration
		p.Load = func(ctx context.Context, id int) (card, error) {
			deadline, _ := ctx.Deadline()
			remaining = time.Until(deadline)
			<-ctx.Done()
			if id == 1 {
				return card{}, ctx.Err()
			}
			return card{id, "final"}, nil
		}
		f.hook.onGetCtx = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		v := f.view(t, p)
		start := time.Now()
		if _, err := v.Get(t.Context(), 1); !errors.Is(err, context.DeadlineExceeded) ||
			time.Since(start) != 450*time.Millisecond || remaining != 330*time.Millisecond {
			t.Fatalf("GET and source took %v, source budget %v, error %v", time.Since(start), remaining, err)
		}
		f.hook.onGetCtx = nil
		if got, err := v.Get(t.Context(), 2); err != nil || got != (card{2, "final"}) || f.hook.setCalls.Load() != 0 {
			t.Fatal("expired fill changed a successful read or attempted SET")
		}
		f.hook.takeCmds()
		f.hook.onWriteCtx = func(ctx context.Context) {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != 90*time.Millisecond {
				t.Error("cache write did not respect its budget")
			}
		}
		v = f.view(t, projection())
		if got, err := v.Get(t.Context(), 3); err != nil || got != (card{3, "local"}) {
			t.Fatalf("refill: %+v, %v", got, err)
		}
		if got := f.hook.takeCmds(); !slices.Equal(got, []string{"get", "set"}) {
			t.Fatalf("commands: %v", got)
		}
	})
}

func TestCloseDetached(t *testing.T) {
	for _, stage := range []string{"during_load", "during_set", "timeout"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t)
				p := projection()
				type requestKey struct{}
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				p.Load = func(ctx context.Context, id int) (card, error) {
					if ctx.Value(requestKey{}) != nil {
						t.Error("source retained request")
					}
					if stage == "during_load" {
						<-release
					} else {
						time.Sleep(400 * time.Millisecond)
					}
					return card{id, "source"}, nil
				}
				f.hook.onWriteCtx = func(ctx context.Context) {
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) != 50*time.Millisecond || ctx.Value(requestKey{}) != nil {
						t.Error("SET did not share the clean load budget")
					}
					<-release
				}
				v := f.view(t, p)
				ctx, cancel := context.WithCancel(context.WithValue(t.Context(), requestKey{}, 1))
				defer cancel()
				left := make(chan error, 1)
				go func() { _, err := v.Get(ctx, 1); left <- err }()
				synctest.Wait()
				cancel()
				if err := <-left; !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				if stage != "during_load" {
					time.Sleep(400 * time.Millisecond)
					synctest.Wait()
				}
				closing, stop := context.WithTimeout(t.Context(), time.Second)
				defer stop()
				closed := make(chan error, 1)
				go func() { closed <- f.resources.Close(closing) }()
				synctest.Wait()
				select {
				case err := <-closed:
					t.Fatalf("closed under detached reader: %v", err)
				default:
				}
				if _, err := v.Get(t.Context(), 1); !errors.Is(err, sharedread.ErrUnavailable) {
					t.Fatal("drained source admitted a reader")
				}
				if stage == "timeout" {
					err := <-closed
					if !errors.Is(err, proc.ErrDrain) || !errors.Is(err, proc.ErrCleanupTimeout) {
						t.Fatalf("timeout: %v", err)
					}
					unblock()
					synctest.Wait()
					if err := f.client.Raw().Close(); err != nil {
						t.Fatalf("client already released after timeout: %v", err)
					}
					return
				}
				unblock()
				if err := <-closed; err != nil || !errors.Is(f.client.Raw().Ping(t.Context()).Err(), goredis.ErrClosed) {
					t.Fatal("cache not closed after drain")
				}
				if stage == "during_load" && f.hook.setCalls.Load() != 0 {
					t.Fatal("new SET after stopping")
				}
				if stage == "during_set" && f.hook.setCalls.Load() != 1 {
					t.Fatal("in-progress SET lost")
				}
			})
		})
	}
}

type serverError struct{ error }

func (serverError) RedisError() {}

func TestLookupOutageWarnings(t *testing.T) {
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))
	f := setup(t)
	v := f.view(t, projection())
	trust := &tls.CertificateVerificationError{Err: errors.New("private-certificate")}
	reply := serverError{errors.New("WRONGTYPE private-key")}
	for i, failure := range []error{os.ErrDeadlineExceeded, errors.New("private-marker"), trust, os.ErrDeadlineExceeded, reply, os.ErrDeadlineExceeded, nil, os.ErrDeadlineExceeded} {
		f.hook.getErr = failure
		if got, err := v.Get(t.Context(), i); err != nil || got != (card{i, "local"}) {
			t.Fatalf("read %d: %+v, %v", i, got, err)
		}
	}
	if strings.Contains(logs.String(), "private-") || f.hook.setCalls.Load() != 1 {
		t.Fatal("expected redacted warnings and one fill on recovery")
	}
	var causes []string
	for line := range strings.Lines(logs.String()) {
		var event struct {
			Cause string `json:"cause"`
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		causes = append(causes, event.Cause)
	}
	if !slices.Equal(causes, []string{"net_timeout", "trust", "net_timeout", "server", "net_timeout", "net_timeout"}) {
		t.Fatalf("warning causes %q", causes)
	}
}

func TestCacheWarningCauses(t *testing.T) {
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))
	for _, tc := range []struct {
		err     error
		outcome string
		cause   string
	}{
		{context.DeadlineExceeded, "timeout", "deadline"},
		{goredis.ErrPoolTimeout, "timeout", "pool_timeout"},
		{os.ErrDeadlineExceeded, "timeout", "net_timeout"},
		{errors.New("NOPERM private-marker"), "denied", "permission"},
		{errors.New("WRONGPASS private-marker"), "denied", "authentication"},
		{errors.New("private-marker"), "error", ""},
	} {
		t.Run(strings.TrimSuffix(tc.outcome+"/"+tc.cause, "/"), func(t *testing.T) {
			logs.Reset()
			f := setup(t)
			f.hook.getErr = tc.err
			view := f.view(t, projection())
			if note, err := view.Get(t.Context(), 1); err != nil || note.Title != "local" {
				t.Fatalf("cache failure changed display: note=%+v err=%v", note, err)
			}
			var event map[string]any
			if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
				t.Fatalf("expected one warning: %v", err)
			}
			if event["level"] != "WARN" || event["msg"] != "valkey" || event["command"] != "get" ||
				event["outcome"] != tc.outcome || strings.Contains(logs.String(), "private-marker") {
				t.Fatalf("unexpected cache warning: %s", logs.String())
			}
			if cause, present := event["cause"]; present != (tc.cause != "") || (present && cause != tc.cause) {
				t.Fatalf("cause = %v, want %q", cause, tc.cause)
			}
		})
	}
}

func TestInvalidCopyWarningCauses(t *testing.T) {
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))
	for _, tc := range []struct {
		cause    string
		payload  string
		validate bool
	}{
		{"decode", `{"id":"private-value","title":"invalid"}`, false},
		{"validation", `{"id":1,"title":"private-value"}`, true},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			logs.Reset()
			f := setup(t)
			f.hook.values["private-key"] = tc.payload
			validated := false
			value, lookup := valkeyview.JSON[card](f.client, time.Second).Get(t.Context(), "private-key", func(card) error {
				validated = true
				return errors.New("private-error")
			})
			if value != (card{}) || lookup != sharedread.Refill || validated != tc.validate {
				t.Fatalf("value=%+v lookup=%v validated=%v", value, lookup, validated)
			}
			var event map[string]any
			if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
				t.Fatalf("expected one warning: %v", err)
			}
			if event["level"] != "WARN" || event["msg"] != "valkey" || event["command"] != "get" ||
				event["outcome"] != "invalid" || event["cause"] != tc.cause || strings.Contains(logs.String(), "private-") {
				t.Fatalf("unexpected cache warning: %s", logs.String())
			}
		})
	}
}
