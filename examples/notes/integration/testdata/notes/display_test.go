//go:build integration

package legacy

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/valkeyview"
)

type displayNote struct {
	ID       int64  `json:"id"`
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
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

type previewTrace struct {
	mu          sync.Mutex
	reader      *pgxpool.Pool
	events      []string
	afterSelect func()
	afterUpdate func()
	beforeDel   func(context.Context)
}

func (p *previewTrace) setReader(reader *pgxpool.Pool) {
	p.mu.Lock()
	p.reader = reader
	p.mu.Unlock()
}

func (p *previewTrace) readerPool() *pgxpool.Pool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reader
}

func (p *previewTrace) reset() {
	p.mu.Lock()
	p.events = nil
	p.afterSelect = nil
	p.mu.Unlock()
}

func (p *previewTrace) setAfterSelect(fn func()) {
	p.mu.Lock()
	p.afterSelect = fn
	p.mu.Unlock()
}

func (p *previewTrace) appendEvent(ev string) {
	p.mu.Lock()
	p.events = append(p.events, ev)
	p.mu.Unlock()
}

func (p *previewTrace) takeEvents() []string {
	p.mu.Lock()
	out := p.events
	p.events = nil
	p.mu.Unlock()
	return out
}

func (p *previewTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	p.appendEvent("source")
	return ctx
}

func (p *previewTrace) TraceQueryEnd(_ context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err == nil && data.CommandTag.Update() && p.afterUpdate != nil {
		p.afterUpdate()
	}
	p.mu.Lock()
	run := p.afterSelect
	if data.Err == nil && data.CommandTag.Select() && run != nil {
		p.afterSelect = nil
	} else {
		run = nil
	}
	p.mu.Unlock()
	if run != nil {
		run()
	}
}

func (*previewTrace) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (*previewTrace) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (p *previewTrace) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		name := cmd.Name()
		if name == "del" && p.beforeDel != nil {
			p.beforeDel(ctx)
		}
		if reader := p.readerPool(); name == "set" && reader != nil && reader.Stat().AcquiredConns() != 0 {
			p.appendEvent("lease")
		}
		p.appendEvent(name)
		return next(ctx, cmd)
	}
}

func (p *previewTrace) show(t *testing.T, ctx context.Context, v *display.View, id int64, want display.Note, wantErr error, events string) {
	t.Helper()
	got, err := v.Get(ctx, id)
	observed := p.takeEvents()
	if got != want || !errors.Is(err, wantErr) || strings.Join(observed, " ") != events {
		t.Fatalf("unexpected display outcome %T, matching note=%t, observed steps=%v", err, got == want, observed)
	}
}

type previewEnv struct {
	writer   store
	reader   *pgxpool.Pool
	observer *pgx.Conn
	notes    store
	cache    *observedCache
	witness  *goredis.Client
	admin    *goredis.Client
	trace    *previewTrace
	before   display.Note
	after    display.Note
}

type observedCache struct {
	*goredis.Client
	managed *valkeyview.Client
}

func assemble(t *testing.T, build func(*proc.Scope) error) {
	t.Helper()
	r, err := proc.Assemble(build)
	t.Cleanup(func() {
		ctx, cancel := cleanupContext(t)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func testStore(t *testing.T, pool *pgxpool.Pool) store {
	t.Helper()
	var s store
	assemble(t, func(life *proc.Scope) error {
		var err error
		s, err = postgresNotes(life, pool)
		return err
	})
	return s
}

func testView(t *testing.T, s store, c *observedCache) *display.View {
	t.Helper()
	var cache *valkeyview.Client
	if c != nil {
		cache = c.managed
	}
	v, err := display.New(s.source, cache, display.DatabaseKey, s.readDisplay, func(ctx context.Context, _ int64) error {
		if reader, ok := ctx.(*subscriptionContext); ok && reader.revoked.Load() {
			return display.ErrPermission
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func attachCache(t *testing.T, cfg *redis.Config) *observedCache {
	t.Helper()
	var cache *valkeyview.Client
	assemble(t, func(life *proc.Scope) error {
		var err error
		cache, err = display.Attach(life, cfg)
		return err
	})
	return &observedCache{cache.Raw(), cache}
}

func newDisplayCache(t *testing.T) *observedCache {
	t.Helper()
	return attachCache(t, &redis.Config{
		Address: "127.0.0.1:6380", User: "notes_display", MaxConns: 1,
		PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
	})
}

func setupPreviewEnv(t *testing.T, ctx context.Context) *previewEnv {
	t.Helper()
	writer, err := postgres.NewPool(ctx, "notes", postgres.Config{
		Address: "127.0.0.1:5432", Database: "notes", User: "notes_app", MaxConns: 1,
		PasswordFile: "/run/probe/notes_app", CAFile: "/run/probe/ca.crt",
	})
	if err != nil {
		t.Fatal("application pool failed")
	}
	t.Cleanup(writer.Close)
	cfg := writer.Config()
	operator := cfg.ConnConfig.Copy()
	password, err := os.ReadFile("/run/probe/postgres")
	if err != nil {
		t.Fatal("operator credentials unavailable")
	}
	operator.User, operator.Password = "postgres", string(password)
	observer, err := pgx.ConnectConfig(ctx, operator)
	if err != nil {
		t.Fatal("observer connection failed")
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = observer.Close(cleanCtx)
	})
	if _, err := observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'before' FROM generate_series(140,149) id`); err != nil {
		t.Fatal("could not seed display cases")
	}
	trace := &previewTrace{}
	readerCfg := writer.Config()
	readerCfg.MaxConns = 4
	readerCfg.ConnConfig.Tracer = trace
	reader, err := pgxpool.NewWithConfig(ctx, readerCfg)
	if err != nil {
		t.Fatal("reader pool failed")
	}
	t.Cleanup(reader.Close)
	if writer.Ping(ctx) != nil {
		t.Fatal("application login failed")
	}
	for range readerCfg.MaxConns {
		conn, err := reader.Acquire(ctx)
		if err != nil {
			t.Fatal("could not prepare display connections before tracing reads")
		}
		defer conn.Release()
	}
	trace.reset()
	notes := testStore(t, reader)
	cache, witness := newDisplayCache(t), newDisplayCache(t)
	adminOpts := *witness.Options()
	adminPassword, err := os.ReadFile("/run/probe/valkey_admin")
	if err != nil {
		t.Fatal("cache operator credentials unavailable")
	}
	adminOpts.Username = "operator"
	adminOpts.Password = string(adminPassword)
	admin := goredis.NewClient(&adminOpts)
	t.Cleanup(func() { _ = admin.Close() })
	if cache.Del(ctx, "local:notes:display:v2:1:public:ru:140", "local:notes:display:v2:1:public:ru:141").Err() != nil {
		t.Fatal("cache setup failed")
	}
	trace.setReader(reader)
	cache.AddHook(trace)
	return &previewEnv{
		writer:   testStore(t, writer),
		reader:   reader,
		observer: observer,
		notes:    notes,
		cache:    cache,
		witness:  witness.Client,
		admin:    admin,
		trace:    trace,
		before:   display.Note{Title: "before", Revision: 1},
		after:    display.Note{Title: "after", Revision: 2},
	}
}

func TestPreview(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	env := setupPreviewEnv(t, ctx)

	t.Run("mixed_gets", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		before := env.reads(t, ctx)
		env.mixedGets(t, ctx)
		metrics := oteltest.CollectMetrics(t, reader)
		checkCommands(t, metrics, map[string]uint64{"get/miss": 2, "get/error": 2, "set/ok": 1})
		counts := displayCounts(t, metrics)
		if !maps.Equal(counts, map[string]int64{"reader": 4, "load": 2, "source": 2}) || env.reads(t, ctx)-before != 2 {
			t.Fatalf("expected one SELECT per pair of readers, got %v", counts)
		}
	})
	t.Run("late_set", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		env.lateSet(t, ctx)
		checkCommands(t, oteltest.CollectMetrics(t, reader), map[string]uint64{"get/miss": 3, "get/hit": 1, "set/ok": 2, "del/ok": 1})
	})
	t.Run("readers", func(t *testing.T) { env.readers(t, ctx) })
	t.Run("contention", func(t *testing.T) { env.contention(t, ctx) })
	t.Run("pools", func(t *testing.T) { env.pools(t, ctx) })
	t.Run("admission", func(t *testing.T) { env.admission(t, ctx) })
	t.Run("canceled_rename", func(t *testing.T) { env.canceledRename(t, ctx) })
}

func checkCommands(t *testing.T, metrics map[string]metricdata.Metrics, want map[string]uint64) {
	t.Helper()
	got := map[string]uint64{}
	for _, point := range oteltest.HistogramPoints(t, metrics, "valkey_command_duration_seconds") {
		cmd, _ := point.Attributes.Value("cache.command")
		outcome, _ := point.Attributes.Value("cache.outcome")
		if point.Attributes.Len() != 2 || point.Sum <= 0 {
			t.Error("unexpected cache command attributes or missing duration")
		}
		got[cmd.AsString()+"/"+outcome.AsString()] = point.Count
	}
	if !maps.Equal(got, want) {
		t.Errorf("cache commands = %v, want %v", got, want)
	}
}

func (e *previewEnv) canceledRename(t *testing.T, ctx context.Context) {
	view := testView(t, e.notes, e.cache)
	editor := e.writer
	editor.Invalidate = view.Invalidate
	edit := notes.Edit{ID: 142, Expected: 1, Op: [16]byte{142}, Title: "after"}
	e.trace.reset()
	e.trace.show(t, ctx, view, edit.ID, e.before, nil, "get source set")
	cancelAfter := func(phase string) (notes.EditResult, error) {
		call, cancel := context.WithCancel(ctx)
		defer cancel()
		logs := phaseLog{cancelAfter: phase, cancel: cancel}
		defer slog.SetDefault(slog.Default())
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		result, err := editor.Rename(call, alice, edit)
		if !errors.Is(call.Err(), context.Canceled) {
			t.Fatalf("missed cancellation after %s", phase)
		}
		return result, err
	}
	if result, err := cancelAfter("write"); !errors.Is(err, context.Canceled) || result != (notes.EditResult{}) {
		t.Fatal("canceled write exposed a provisional revision")
	}
	var rolledBack bool
	if err := e.observer.QueryRow(ctx, `SELECT revision=1 AND title='before'
		AND NOT EXISTS(SELECT FROM app.edit WHERE space_id=1 AND note_id=142)
		FROM app.note WHERE space_id=1 AND id=142`).Scan(&rolledBack); err != nil || !rolledBack {
		t.Fatal("canceled write was not rolled back")
	}
	e.trace.show(t, ctx, view, edit.ID, e.before, nil, "get")
	if result, err := cancelAfter("commit"); err != nil || result != (notes.EditResult{Revision: 2, Changed: true}) {
		t.Fatal("cancellation after commit lost the confirmed revision")
	}
	e.trace.show(t, ctx, view, edit.ID, e.before, nil, "get")
	if got, err := editor.readDisplay(ctx, edit.ID); err != nil || got != e.after {
		t.Fatal("direct read did not see the confirmed change")
	}
}

func (e *previewEnv) lateSet(t *testing.T, ctx context.Context) {
	const key = "local:notes:display:v2:1:public:ru:140"
	if _, err := e.observer.Exec(ctx, "UPDATE app.note SET revision=7 WHERE space_id=1 AND id=140"); err != nil {
		t.Fatal("could not prepare prior revision")
	}
	if e.witness.Del(ctx, key).Err() != nil {
		t.Fatal("could not clear the display")
	}
	prior := display.Note{Title: "before", Revision: 7}
	current := display.Note{Title: "after", Revision: 8}
	edit := notes.Edit{ID: 140, Expected: 7, Op: [16]byte{140}, Title: "after"}
	view := testView(t, e.notes, e.cache)
	editor := e.writer
	editor.Invalidate = view.Invalidate
	e.trace.reset()
	e.trace.beforeDel = func(delCtx context.Context) {
		deadline, ok := delCtx.Deadline()
		if !ok || time.Until(deadline) > 90*time.Millisecond || e.writer.DB.Stat().AcquiredConns() != 0 {
			t.Error("DEL lacked a short deadline or held the writer connection")
		}
		var committed bool
		err := e.observer.QueryRow(ctx, `SELECT revision=8 AND title='after'
			AND EXISTS(SELECT FROM app.edit WHERE space_id=1 AND actor=7 AND op=$1 AND note_id=140 AND expected=7 AND title='after')
			FROM app.note WHERE space_id=1 AND id=140`, edit.Op).Scan(&committed)
		if err != nil || !committed {
			t.Error("change and receipt were not visible before DEL")
		}
	}
	defer func() { e.trace.beforeDel = nil }()
	follower := e.twoReaders(t, ctx, view, e.cache, 140, false, func() {
		if e.witness.Set(ctx, key, `{"id":140,"title":"before","revision":7}`, 2*time.Second).Err() != nil {
			t.Fatal("could not warm the display before rename")
		}
		result, err := editor.Rename(ctx, alice, edit)
		if err != nil || result != (notes.EditResult{Revision: 8, Changed: true}) {
			t.Fatal("concurrent edit failed")
		}
		if !errors.Is(e.witness.Get(ctx, key).Err(), goredis.Nil) {
			t.Fatal("invalidation did not remove the old value")
		}
	})
	if got := strings.Join(e.trace.takeEvents(), " "); got != "get source get del set" || follower.note != prior || follower.err != nil {
		t.Fatalf("subscriber lost the original snapshot or command order: %s", got)
	}
	raw, err := e.witness.Get(ctx, key).Bytes()
	var cached displayNote
	if err != nil || json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) != nil ||
		cached.ID != 140 || cached.Revision != 7 || cached.Title != "before" {
		t.Fatal("late fill lost the original cached value")
	}
	pttl, err := e.admin.PTTL(ctx, key).Result()
	if err != nil || pttl <= 0 || pttl > 2*time.Second {
		t.Fatal("late fill exceeded bounded TTL")
	}
	replay, err := editor.Rename(ctx, alice, edit)
	if err != nil || replay != (notes.EditResult{Revision: 8}) {
		t.Fatal("expected the original receipt")
	}
	e.trace.show(t, ctx, view, 140, prior, nil, "get")
	cfg, err := service.Load[Config]("/config/service.yaml")
	if err != nil {
		t.Fatal(err)
	}
	server := serveNotes(t, &ServiceContext{Config: cfg, Notes: editor, Display: view, allowed: func() bool { return true }})
	defer server.Close()
	expectHTTP(t, server, "/v1/notes/rename", `{"id":140,"expected":7,"title":"from-stale","op":"0c836250-c340-4b2a-9e48-ffde4cac1191"}`, http.StatusConflict, "version_conflict")
	var intact bool
	if err := e.observer.QueryRow(ctx, `SELECT revision=8 AND title='after'
		AND (SELECT count(*)=1 FROM app.edit WHERE space_id=1 AND note_id=140)
		FROM app.note WHERE space_id=1 AND id=140`).Scan(&intact); err != nil || !intact {
		t.Fatal("rejected stale rename altered committed state")
	}
	if got, err := editor.readDisplay(ctx, 140); err != nil || got != current {
		t.Fatal("authoritative read followed the late fill")
	}
	if ttl, err := e.admin.PTTL(ctx, key).Result(); err != nil || ttl <= 0 || ttl > pttl {
		t.Fatal("stale display lost or extended its TTL")
	}
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		err := e.witness.Get(ctx, key).Err()
		if errors.Is(err, goredis.Nil) {
			return struct{}{}, nil
		}
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		return struct{}{}, errors.New("late fill has not expired")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(3*time.Second)); err != nil {
		t.Fatal("late fill did not expire")
	}
	e.trace.show(t, ctx, view, 140, current, nil, "get source set")
}

func unavailableCache(t *testing.T) *observedCache {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("could not reserve closed cache port")
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()
	return attachCache(t, &redis.Config{
		Address: deadAddr, User: "notes_display", MaxConns: 1,
		PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
	})
}

func (e *previewEnv) contention(t *testing.T, ctx context.Context) {
	deadCache := unavailableCache(t)
	t.Run("valkey_unavailable", func(t *testing.T) { e.checkReserve(t, ctx, deadCache, 144) })
	t.Run("no_cache", func(t *testing.T) { e.checkReserve(t, ctx, nil, 145) })
	t.Run("recovery", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		before := e.reads(t, ctx)
		e.recoverCache(t, ctx)
		metrics := oteltest.CollectMetrics(t, reader)
		checkCommands(t, metrics, map[string]uint64{"get/timeout": 3, "get/invalid": 2, "get/miss": 1, "get/hit": 2, "set/ok": 1})
		counts := displayCounts(t, metrics)
		if !maps.Equal(counts, map[string]int64{"reader": 8, "load": 6, "source": 3, "source_rejected": 3}) || e.reads(t, ctx)-before != 3 {
			t.Fatalf("expected three SELECT statements during recovery, got %v", counts)
		}
	})
}

func (e *previewEnv) pools(t *testing.T, ctx context.Context) {
	singleCfg := e.writer.DB.Config()
	singleCfg.MaxConns = 1
	singleCfg.ConnConfig.Tracer = e.trace
	single, err := pgxpool.NewWithConfig(ctx, singleCfg)
	if err != nil {
		t.Fatal("single pool failed")
	}
	t.Cleanup(single.Close)
	if single.Ping(ctx) != nil {
		t.Fatal("single pool login failed")
	}
	cached := display.Note{Title: "cached", Revision: 9}
	const key = "local:notes:display:v2:1:public:ru:141"
	data, err := json.Marshal(displayNote{ID: 141, Title: cached.Title, Revision: cached.Revision})
	if err != nil || e.witness.Set(ctx, key, data, time.Minute).Err() != nil {
		t.Fatal("cache seed failed")
	}
	e.trace.reset()
	source := testStore(t, single)
	view := testView(t, source, e.cache)
	busy, err := single.Acquire(ctx)
	if err != nil {
		t.Fatal("could not borrow the database connection")
	}
	releaseBusy := sync.OnceFunc(busy.Release)
	defer releaseBusy()
	e.trace.show(t, ctx, view, 141, cached, nil, "get")
	hold := e.cache.Conn()
	defer hold.Close()
	if hold.Get(ctx, key).Err() != nil {
		t.Fatal("could not borrow the cache connection")
	}
	e.trace.takeEvents()
	timeouts := e.cache.PoolStats().Timeouts
	canceled := single.Stat().CanceledAcquireCount()
	e.trace.show(t, ctx, view, 141, display.Note{}, notes.ErrUnavailable, "get")
	releaseBusy()
	e.trace.show(t, ctx, view, 141, e.before, nil, "get source")
	if single.Stat().CanceledAcquireCount() != canceled+1 || e.cache.PoolStats().Timeouts != timeouts+2 {
		t.Fatal("expected one database wait and two cache waits")
	}
	t.Run("release", func(t *testing.T) { e.singleRelease(t, ctx, source) })
}
