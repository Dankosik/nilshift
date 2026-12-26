package display

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"example.com/backend/examples/notes/internal/title"
)

const (
	maxDisplayParticipants = 8
	displayTTL             = 2 * time.Second
	getTimeout             = 120 * time.Millisecond
	sharedLoadTimeout      = 450 * time.Millisecond
	writeTimeout           = 90 * time.Millisecond
)

var (
	ErrPermission  = errors.New("display permission denied")
	ErrUnavailable = errors.New("display unavailable")
	ErrNotFound    = errors.New("display not found")
)

type Note struct {
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

type displayNote struct {
	ID       int64  `json:"id"`
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

type displayLookup struct {
	key string
	id  int64
}

type cacheDisposition uint8

const (
	cacheBypass cacheDisposition = iota
	cacheRefill
	cacheHit
)

type Source struct {
	load  func(context.Context, int64) (Note, error)
	slots chan struct{}
}

func PostgresSource(maxConns int32, load func(context.Context, int64) (Note, error)) Source {
	const writeAndReadinessReserve = 2
	return Source{load: load, slots: make(chan struct{}, max(1, maxConns-writeAndReadinessReserve))}
}

type Preview struct {
	Source
	cache                *redis.Client
	draining             func() bool
	group                singleflight.Group
	initParticipantSlots sync.Once
	participantSlots     chan struct{}
	inFlight             sync.WaitGroup
}

func (p *Preview) displayKey(id int64) string {
	if p.slots == nil {
		return fmt.Sprintf("local:notes:display:immutable:v2:1:public:ru:%d", id)
	}
	return fmt.Sprintf("local:notes:display:v2:1:public:ru:%d", id)
}

func (s Source) Preview(cache *redis.Client, draining func() bool) *Preview {
	view := &Preview{Source: s, cache: cache, draining: draining}
	if view.slots == nil {
		view.load = immutable
	}
	return view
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

func (p *Preview) isDraining() bool {
	return p.draining != nil && p.draining()
}

func (p *Preview) Wait() {
	if p != nil {
		p.inFlight.Wait()
	}
}

func (p *Preview) Show(ctx context.Context, id int64, allowed func() bool) (Note, error) {
	if p == nil {
		return Note{}, ErrUnavailable
	}
	if allowed == nil || !allowed() {
		return Note{}, ErrPermission
	}
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	p.initParticipantSlots.Do(func() { p.participantSlots = make(chan struct{}, maxDisplayParticipants) })
	select {
	case p.participantSlots <- struct{}{}:
	default:
		reportDisplayRejection(ctx, routeRejected)
		return Note{}, ErrUnavailable
	}
	p.inFlight.Add(1)
	activeDisplay(ctx, participantWork, 1)
	countDisplay(ctx, "reader")
	detached := false
	defer func() {
		if !detached {
			p.finishDisplay(ctx)
		}
	}()
	lookup := displayLookup{key: p.displayKey(id), id: id}
	note, disposition := p.getCached(ctx, lookup)
	var err error
	if disposition != cacheHit {
		if err := ctx.Err(); err != nil {
			countDisplay(ctx, "canceled")
			return Note{}, err
		}
		ch := p.sharedLoad(lookup, disposition) //nolint:contextcheck // Shared work must not inherit request values or cancellation.
		select {
		case <-ctx.Done():
			countDisplay(ctx, "canceled")
			detached = true
			go func() { //nolint:contextcheck,gosec // G118: Detached cleanup must not retain the request.
				<-ch
				p.finishDisplay(context.Background())
			}()
			return Note{}, ctx.Err()
		case res := <-ch:
			var ok bool
			note, ok = res.Val.(Note)
			err = res.Err
			if !ok && err == nil {
				err = ErrUnavailable
			}
		}
	}
	if err := ctx.Err(); err != nil {
		countDisplay(ctx, "canceled")
		return Note{}, err
	}
	if !allowed() {
		return Note{}, ErrPermission
	}
	return note, err
}

func (p *Preview) finishDisplay(ctx context.Context) {
	activeDisplay(ctx, participantWork, -1)
	<-p.participantSlots
	p.inFlight.Done()
}

func (p *Preview) sharedLoad(lookup displayLookup, disposition cacheDisposition) <-chan singleflight.Result {
	return p.group.DoChan(lookup.key, func() (result any, err error) {
		defer func() {
			if recover() != nil {
				slog.Error("notes display", slog.String("outcome", "panic"))
				result, err = nil, errors.New("display load failed")
			}
		}()
		sharedCtx, cancel := context.WithTimeout(context.Background(), sharedLoadTimeout)
		defer cancel()
		countDisplay(sharedCtx, "load")
		activeDisplay(sharedCtx, "load", 1)
		defer activeDisplay(sharedCtx, "load", -1)
		loaded, err := p.loadSource(sharedCtx, lookup.id)
		if err != nil {
			return Note{}, err
		}
		if disposition == cacheRefill && !p.isDraining() {
			p.setCached(sharedCtx, lookup, loaded)
		}
		return loaded, nil
	})
}

func (s Source) loadSource(ctx context.Context, id int64) (Note, error) {
	if s.slots != nil {
		select {
		case s.slots <- struct{}{}:
			defer func() { <-s.slots }()
		default:
			reportDisplayRejection(ctx, postgresRejected)
			return Note{}, ErrUnavailable
		}
	}
	countDisplay(ctx, "source")
	if s.slots == nil && s.load == nil {
		return immutable(ctx, id)
	}
	return s.load(ctx, id)
}

func (p *Preview) getCached(ctx context.Context, lookup displayLookup) (Note, cacheDisposition) {
	if p.cache == nil {
		countDisplay(ctx, "disabled")
		return Note{}, cacheBypass
	}
	getCtx, cancel := context.WithTimeout(ctx, getTimeout)
	defer cancel()
	start := time.Now()
	raw, err := p.cache.Get(getCtx, lookup.key).Bytes()
	elapsed := time.Since(start)
	note, disposition, signal := classifyDisplayLookup(raw, err, lookup.id)
	recordCommand(ctx, "get", elapsed, signal)
	return note, disposition
}

func classifyDisplayLookup(raw []byte, err error, id int64) (Note, cacheDisposition, cacheSignal) {
	if errors.Is(err, redis.Nil) {
		return Note{}, cacheRefill, cacheSignal{outcome: "miss"}
	}
	if err != nil {
		return Note{}, cacheBypass, commandOutcome(err)
	}
	var cached displayNote
	if json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) == nil &&
		cached.ID == id && cached.Revision > 0 && title.Valid(cached.Title) {
		return Note{Title: cached.Title, Revision: cached.Revision}, cacheHit, cacheSignal{outcome: "hit"}
	}
	return Note{}, cacheRefill, cacheSignal{outcome: cacheInvalid}
}

func (p *Preview) setCached(ctx context.Context, lookup displayLookup, note Note) {
	raw, err := json.Marshal(displayNote{ID: lookup.id, Title: note.Title, Revision: note.Revision})
	if err != nil {
		return
	}
	setCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	if setCtx.Err() != nil {
		return
	}
	start := time.Now()
	err = p.cache.Set(setCtx, lookup.key, raw, displayTTL).Err()
	recordCommand(ctx, "set", time.Since(start), commandOutcome(err))
}

func (p *Preview) Invalidate(ctx context.Context, id int64) {
	if p == nil || p.cache == nil || ctx.Err() != nil || p.isDraining() {
		return
	}
	delCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	key := p.displayKey(id)
	start := time.Now()
	err := p.cache.Del(delCtx, key).Err()
	recordCommand(ctx, "del", time.Since(start), commandOutcome(err))
}
