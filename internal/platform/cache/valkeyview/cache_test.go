package valkeyview_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"maps"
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

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type cacheHook struct {
	mu         sync.Mutex
	values     map[string]string
	cmds       []string
	beforeGet  func(context.Context) error
	beforeSet  func(context.Context) error
	expiration []any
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
		var err error
		switch cmd.Name() {
		case "ping":
			return next(ctx, cmd)
		case "get":
			if h.beforeGet != nil {
				err = h.beforeGet(ctx)
			}
		case "set":
			if h.beforeSet != nil {
				err = h.beforeSet(ctx)
			}
		default:
			return errors.New("unexpected command")
		}

		h.mu.Lock()
		defer h.mu.Unlock()
		h.cmds = append(h.cmds, cmd.Name())
		if err != nil {
			return err
		}
		key, _ := cmd.Args()[1].(string)
		switch c := cmd.(type) {
		case *goredis.StringCmd:
			val, ok := h.values[key]
			if !ok {
				return goredis.Nil
			}
			c.SetVal(val)
		case *goredis.StatusCmd:
			switch v := c.Args()[2].(type) {
			case []byte:
				h.values[key] = string(v)
			case string:
				h.values[key] = v
			}
			h.expiration = c.Args()[3:]
			c.SetVal("OK")
		default:
			return errors.New("unexpected command type")
		}
		return nil
	}
}

func (h *cacheHook) requireCommands(t *testing.T, want ...string) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Equal(h.cmds, want) {
		t.Fatalf("cache commands %v, want %v", h.cmds, want)
	}
	h.cmds = nil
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
		Name: "cards", Participants: 2, LoadTimeout: 450 * time.Millisecond,
		KeyParts: func(id int) []string { return []string{strconv.Itoa(id)} },
		Load:     func(_ context.Context, id int) (card, error) { return card{id, "local"}, nil },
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

func TestCacheAside(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	f := setup(t)
	h := f.hook
	p := projection()
	p.KeyParts = func(id int) []string { return []string{"a:b", "", "c%", strconv.Itoa(id)} }
	const key = "a%3Ab::c%25:42"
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
	require := func(ctx context.Context, expected card, target error, commands ...string) {
		t.Helper()
		got, err := v.Get(ctx, 42)
		if got != expected || !errors.Is(err, target) {
			t.Fatalf("got %+v (%v), want %+v (%v)", got, err, expected, target)
		}
		h.requireCommands(t, commands...)
	}
	require(t.Context(), want, nil, "get", "set")
	if h.values[key] == "" {
		t.Fatalf("no cached card at %q", key)
	}
	if !slices.Equal(h.expiration, []any{"ex", int64(2)}) && !slices.Equal(h.expiration, []any{"px", int64(2000)}) {
		t.Fatalf("expected two-second expiration, got %v", h.expiration)
	}
	require(t.Context(), card{}, denied, "get")
	grants = 100
	require(t.Context(), want, nil, "get")
	if loads.Load() != 1 {
		t.Fatal("warm reads accessed source")
	}
	for _, bad := range []string{"corrupt", `{"id":42,"title":"other","extra":1}`, `{"id":99,"title":"other"}`} {
		h.values[key] = bad
		require(t.Context(), want, nil, "get", "set")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require(canceled, card{}, context.Canceled)
	copies := valkeyview.JSON[card](f.client, time.Second)
	copies.Set(canceled, key, want)
	h.requireCommands(t)
	f.resources.Stop()
	copies.Set(t.Context(), key, want)
	h.requireCommands(t)
	require(t.Context(), want, nil, "get")
	delete(h.values, key)
	require(t.Context(), want, nil, "get")
	got := map[string]uint64{}
	for _, point := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "valkey_command_duration_seconds") {
		cmd, _ := point.Attributes.Value("cache.command")
		outcome, _ := point.Attributes.Value("cache.outcome")
		if point.Attributes.Len() != 2 || point.Sum <= 0 {
			t.Fatalf("unexpected cache command attributes (%d) or duration (%v)", point.Attributes.Len(), point.Sum)
		}
		got[cmd.AsString()+"/"+outcome.AsString()] = point.Count
	}
	wantMetrics := map[string]uint64{"get/miss": 2, "get/hit": 3, "get/invalid": 3, "set/ok": 4}
	if !maps.Equal(got, wantMetrics) {
		t.Fatalf("valkey command metrics = %v, want %v", got, wantMetrics)
	}
}

type brokenCodec int

func (*brokenCodec) UnmarshalJSON([]byte) error  { panic("private-decoder") }
func (brokenCodec) MarshalJSON() ([]byte, error) { panic("private-encoder") }

func TestCodecFailures(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	f := setup(t)
	logs := oteltest.CaptureLogs(t)
	v, err := sharedread.New(f.source, sharedread.Projection[int, brokenCodec]{
		Name: "prices", Participants: 1, LoadTimeout: time.Second, KeyParts: projection().KeyParts, AuthorizeDelivery: projection().AuthorizeDelivery,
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
	f.hook.requireCommands(t, "get", "get")
	if strings.Contains(logs.String(), "private-") || strings.Count(logs.String(), `"cause":"codec"`) != 3 {
		t.Fatal("expected redacted codec diagnostics")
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

	logs.Reset()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	valkeyview.JSON[brokenCodec](f.client, time.Second).Set(canceled, "4", brokenCodec(4))
	f.resources.Stop()
	valkeyview.JSON[brokenCodec](f.client, time.Second).Set(t.Context(), "5", brokenCodec(5))
	f.hook.requireCommands(t)
	if logs.String() != "" {
		t.Fatalf("canceled or stopping Set encoded value: %s", logs.String())
	}
}

func TestValidatePanicNotMisclassifiedAsCodec(t *testing.T) {
	f := setup(t)
	logs := oteltest.CaptureLogs(t)
	var loads atomic.Int32
	p := projection()
	p.Load = func(_ context.Context, id int) (card, error) {
		loads.Add(1)
		return card{id, "source"}, nil
	}
	p.Validate = func(int, card) error {
		panic("private-validator")
	}
	v := f.view(t, p)
	f.hook.values["1"] = `{"id":1,"title":"cached"}`
	if got, err := v.Get(t.Context(), 1); err == nil || got != (card{}) {
		t.Fatalf("validator panic returned (%+v, %v), want error", got, err)
	}
	if loads.Load() != 0 {
		t.Fatalf("validator panic fell through to source (%d loads)", loads.Load())
	}
	if strings.Contains(logs.String(), `"cause":"codec"`) || strings.Contains(logs.String(), "private-") || !strings.Contains(logs.String(), `"outcome":"panic"`) {
		t.Fatalf("unexpected diagnostic for validator panic: %s", logs.String())
	}
}

func TestInvalidTTLSetRefused(t *testing.T) {
	f := setup(t)
	logs := oteltest.CaptureLogs(t)
	for _, ttl := range []time.Duration{0, goredis.KeepTTL, -time.Second, 500 * time.Microsecond, time.Millisecond + time.Nanosecond} {
		valkeyview.JSON[card](f.client, ttl).Set(t.Context(), "k", card{ID: 1, Title: "draft"})
		valkeyview.JSON[brokenCodec](f.client, ttl).Set(t.Context(), "k", brokenCodec(1))
	}
	f.hook.requireCommands(t)
	if logs.String() != "" {
		t.Fatalf("invalid TTL Set encoded or logged: %s", logs.String())
	}
}

func TestNilValidateFailsClosed(t *testing.T) {
	f := setup(t)
	logs := oteltest.CaptureLogs(t)
	f.hook.values["1"] = `{"id":1,"title":"cached"}`
	got, lookup := valkeyview.JSON[card](f.client, time.Second).Get(t.Context(), "1", nil)
	if got != (card{}) || lookup != sharedread.Bypass {
		t.Fatalf("nil validate = (%+v, %v), want (zero, Bypass)", got, lookup)
	}
	f.hook.requireCommands(t)
	if !strings.Contains(logs.String(), `"command":"get"`) || !strings.Contains(logs.String(), `"outcome":"error"`) || !strings.Contains(logs.String(), `"cause":"validation"`) {
		t.Fatalf("unexpected diagnostic for nil validate: %s", logs.String())
	}
}

func TestCanceledLookupEmitsNoWarning(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	logs := oteltest.CaptureLogs(t)
	f := setup(t)
	f.hook.beforeGet = func(context.Context) error { return context.Canceled }
	if got, lookup := valkeyview.JSON[card](f.client, time.Second).Get(t.Context(), "1", func(card) error { return nil }); got != (card{}) || lookup != sharedread.Bypass {
		t.Fatalf("canceled Get = (%+v, %v), want (zero, Bypass)", got, lookup)
	}
	if logs.String() != "" {
		t.Fatalf("canceled lookup logged unexpected warning: %s", logs.String())
	}
	points := oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "valkey_command_duration_seconds")
	if len(points) != 1 {
		t.Fatalf("expected one histogram point, got %d", len(points))
	}
	outcome, _ := points[0].Attributes.Value("cache.outcome")
	if outcome.AsString() != "canceled" {
		t.Fatalf("cache.outcome = %q, want canceled", outcome.AsString())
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
		f.hook.beforeGet = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		v := f.view(t, p)
		start := time.Now()
		if _, err := v.Get(t.Context(), 1); !errors.Is(err, context.DeadlineExceeded) ||
			time.Since(start) != 450*time.Millisecond || remaining != 330*time.Millisecond {
			t.Fatalf("GET and source took %v, source budget %v, error %v", time.Since(start), remaining, err)
		}
		f.hook.requireCommands(t, "get")
		f.hook.beforeGet = nil
		if got, err := v.Get(t.Context(), 2); err != nil || got != (card{2, "final"}) {
			t.Fatalf("expired fill changed a successful read: %+v, %v", got, err)
		}
		f.hook.requireCommands(t, "get")
		f.hook.beforeSet = func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != 90*time.Millisecond {
				t.Error("cache write did not respect its budget")
			}
			return nil
		}
		v = f.view(t, projection())
		if got, err := v.Get(t.Context(), 3); err != nil || got != (card{3, "local"}) {
			t.Fatalf("refill: %+v, %v", got, err)
		}
		f.hook.requireCommands(t, "get", "set")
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
				f.hook.beforeSet = func(ctx context.Context) error {
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) != 50*time.Millisecond || ctx.Value(requestKey{}) != nil {
						t.Error("SET did not share the clean load budget")
					}
					<-release
					return nil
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
				if stage == "during_set" {
					f.hook.requireCommands(t, "get", "set")
				} else {
					f.hook.requireCommands(t, "get")
				}
			})
		})
	}
}

type serverError struct{ error }

func (serverError) RedisError() {}

func TestLookupOutageWarnings(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	f := setup(t)
	v := f.view(t, projection())
	trust := &tls.CertificateVerificationError{Err: errors.New("private-certificate")}
	reply := serverError{errors.New("WRONGTYPE private-key")}
	failures := []error{
		os.ErrDeadlineExceeded,
		errors.New("private-marker"),
		trust,
		os.ErrDeadlineExceeded,
		reply,
		os.ErrDeadlineExceeded,
		nil,
		os.ErrDeadlineExceeded,
	}
	for i, failure := range failures {
		f.hook.beforeGet = func(context.Context) error { return failure }
		if got, err := v.Get(t.Context(), i); err != nil || got != (card{i, "local"}) {
			t.Fatalf("read %d: %+v, %v", i, got, err)
		}
		if failure == nil {
			f.hook.requireCommands(t, "get", "set")
		} else {
			f.hook.requireCommands(t, "get")
		}
	}
	if strings.Contains(logs.String(), "private-") {
		t.Fatal("expected redacted warnings")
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
	logs := oteltest.CaptureLogs(t)
	for _, tc := range []struct {
		name    string
		err     error
		outcome string
		cause   string
	}{
		{"timeout/deadline", context.DeadlineExceeded, "timeout", "deadline"},
		{"timeout/pool_timeout", goredis.ErrPoolTimeout, "timeout", "pool_timeout"},
		{"timeout/net_timeout", os.ErrDeadlineExceeded, "timeout", "net_timeout"},
		{"denied/permission", serverError{errors.New("NOPERM private-marker")}, "denied", "permission"},
		{"denied/authentication", serverError{errors.New("WRONGPASS private-marker")}, "denied", "authentication"},
		{"error/net_non_timeout", &net.OpError{Op: "dial", Err: errors.New("private-marker")}, "error", ""},
		{"error", errors.New("private-marker"), "error", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.Reset()
			f := setup(t)
			f.hook.beforeGet = func(context.Context) error { return tc.err }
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
	for _, tc := range []struct {
		cause    string
		payload  string
		validate bool
	}{
		{"decode", `{"id":"private-value","title":"invalid"}`, false},
		{"validation", `{"id":1,"title":"private-value"}`, true},
	} {
		t.Run("invalid/"+tc.cause, func(t *testing.T) {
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

func TestSetFailures(t *testing.T) {
	t.Run("permission_denied", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		logs := oteltest.CaptureLogs(t)
		f := setup(t)
		f.hook.beforeSet = func(context.Context) error {
			return serverError{errors.New("NOPERM private-key")}
		}
		v := f.view(t, projection())
		got, err := v.Get(t.Context(), 1)
		if err != nil || got != (card{1, "local"}) {
			t.Fatalf("Get with denied SET = (%+v, %v), want ({1 local}, nil)", got, err)
		}
		f.hook.requireCommands(t, "get", "set")

		var event map[string]any
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatalf("expected one warning: %v", err)
		}
		if event["level"] != "WARN" || event["msg"] != "valkey" || event["command"] != "set" ||
			event["outcome"] != "denied" || event["cause"] != "permission" || strings.Contains(logs.String(), "private-") {
			t.Fatalf("unexpected set warning: %s", logs.String())
		}

		gotMetrics := map[string]uint64{}
		for _, point := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "valkey_command_duration_seconds") {
			cmd, _ := point.Attributes.Value("cache.command")
			outcome, _ := point.Attributes.Value("cache.outcome")
			gotMetrics[cmd.AsString()+"/"+outcome.AsString()] = point.Count
		}
		wantMetrics := map[string]uint64{"get/miss": 1, "set/denied": 1}
		if !maps.Equal(gotMetrics, wantMetrics) {
			t.Fatalf("valkey command metrics = %v, want %v", gotMetrics, wantMetrics)
		}
	})

	t.Run("outage_does_not_suppress_lookup_warning", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		f := setup(t)
		f.hook.beforeSet = func(context.Context) error {
			return os.ErrDeadlineExceeded
		}
		v := f.view(t, projection())
		if got, err := v.Get(t.Context(), 1); err != nil || got != (card{1, "local"}) {
			t.Fatalf("miss + failed set = (%+v, %v)", got, err)
		}
		f.hook.beforeGet = func(context.Context) error {
			return os.ErrDeadlineExceeded
		}
		if got, err := v.Get(t.Context(), 2); err != nil || got != (card{2, "local"}) {
			t.Fatalf("failed get after failed set = (%+v, %v)", got, err)
		}

		var cmds []string
		for line := range strings.Lines(logs.String()) {
			var event struct {
				Command string `json:"command"`
				Outcome string `json:"outcome"`
				Cause   string `json:"cause"`
			}
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				t.Fatal(err)
			}
			cmds = append(cmds, event.Command+"/"+event.Outcome+"/"+event.Cause)
		}
		want := []string{"set/timeout/net_timeout", "get/timeout/net_timeout"}
		if !slices.Equal(cmds, want) {
			t.Fatalf("warnings = %v, want %v", cmds, want)
		}
	})
}
