package notes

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
)

const (
	maxDisplays       = 8
	displayTTL        = 2 * time.Second
	getTimeout        = 120 * time.Millisecond
	sharedLoadTimeout = readBudget
	writeTimeout      = 90 * time.Millisecond
)

var ErrPermission = errors.New("display permission denied")

type displayNote struct {
	ID       int64  `json:"id"`
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

type cacheDisposition uint8

const (
	cacheBypass cacheDisposition = iota
	cacheRefill
	cacheHit
)

type Preview struct {
	spaceID   int64
	immutable bool
	cache     *redis.Client
	draining  func() bool
	load      func(context.Context, int64) (Note, error)
	group     singleflight.Group
	initSlots sync.Once
	slots     chan struct{}
	inFlight  sync.WaitGroup
}

func (p *Preview) displayKey(id int64) string {
	namespace := "local:notes:display:"
	if p.immutable {
		namespace += "immutable:"
	}
	return fmt.Sprintf("%sv2:%d:public:ru:%d", namespace, p.spaceID, id)
}

func NewPreview(notes Notes, cache *redis.Client) *Preview {
	return newPreview(notes, cache, nil)
}

func newPreview(notes Notes, cache *redis.Client, draining func() bool) *Preview {
	return &Preview{spaceID: notes.SpaceID, immutable: notes.DB == nil, load: notes.loadDisplay, cache: cache, draining: draining}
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
	p.initSlots.Do(func() { p.slots = make(chan struct{}, maxDisplays) })
	select {
	case p.slots <- struct{}{}:
	default:
		countDisplay(ctx, routeRejected)
		return Note{}, ErrUnavailable
	}
	p.inFlight.Add(1)
	activeDisplay(ctx, "participant", 1)
	countDisplay(ctx, "reader")
	detached := false
	defer func() {
		if !detached {
			p.finishDisplay(ctx)
		}
	}()
	key := p.displayKey(id)
	note, disposition := p.getCached(ctx, key, id)
	var err error
	if disposition != cacheHit {
		if err := ctx.Err(); err != nil {
			countDisplay(ctx, "canceled")
			return Note{}, err
		}
		ch := p.sharedLoad(key, id, disposition) //nolint:contextcheck // Shared work must not inherit request values or cancellation.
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
	activeDisplay(ctx, "participant", -1)
	<-p.slots
	p.inFlight.Done()
}

func (p *Preview) sharedLoad(key string, id int64, disposition cacheDisposition) <-chan singleflight.Result {
	return p.group.DoChan(key, func() (result any, err error) {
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
		load := p.load
		if load == nil {
			load = (Notes{}).loadDisplay
		}
		loaded, err := load(sharedCtx, id)
		if err != nil {
			return Note{}, err
		}
		if disposition == cacheRefill && !p.isDraining() {
			p.setCached(sharedCtx, key, id, loaded)
		}
		return loaded, nil
	})
}

func (p *Preview) getCached(ctx context.Context, key string, id int64) (Note, cacheDisposition) {
	if p.cache == nil {
		countDisplay(ctx, "disabled")
		return Note{}, cacheBypass
	}
	getCtx, cancel := context.WithTimeout(ctx, getTimeout)
	defer cancel()
	start := time.Now()
	raw, err := p.cache.Get(getCtx, key).Bytes()
	elapsed := time.Since(start)
	if errors.Is(err, redis.Nil) {
		recordCommand(ctx, "get", elapsed, "miss")
		return Note{}, cacheRefill
	}
	if err != nil {
		recordCommand(ctx, "get", elapsed, commandOutcome(err))
		return Note{}, cacheBypass
	}
	var cached displayNote
	if json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) == nil &&
		cached.ID == id && cached.Revision > 0 && validTitle(cached.Title) {
		recordCommand(ctx, "get", elapsed, "hit")
		return Note{Title: cached.Title, Revision: cached.Revision}, cacheHit
	}
	recordCommand(ctx, "get", elapsed, "invalid")
	return Note{}, cacheRefill
}

func (p *Preview) setCached(ctx context.Context, key string, id int64, note Note) {
	raw, err := json.Marshal(displayNote{ID: id, Title: note.Title, Revision: note.Revision})
	if err != nil {
		return
	}
	setCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	if setCtx.Err() != nil {
		return
	}
	start := time.Now()
	err = p.cache.Set(setCtx, key, raw, displayTTL).Err()
	recordCommand(ctx, "set", time.Since(start), commandOutcome(err))
}

func (p *Preview) invalidate(ctx context.Context, id int64) {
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
