package display

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"example.com/backend/examples/notes/internal/title"
)

const (
	displayTTL    = 2 * time.Second
	getTimeout    = 120 * time.Millisecond
	sourceTimeout = 450 * time.Millisecond
	writeTimeout  = 90 * time.Millisecond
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

type cacheDisposition uint8

const (
	cacheBypass cacheDisposition = iota
	cacheRefill
	cacheHit
)

type Preview struct {
	prefix   string
	cache    *redis.Client
	draining func() bool
	load     func(context.Context, int64) (Note, error)
	group    singleflight.Group
	inFlight sync.WaitGroup
}

func (p *Preview) key(id int64) string {
	return fmt.Sprintf("local:notes:display:%s:public:ru:%d", p.prefix, id)
}

func New(prefix string, cache *redis.Client, draining func() bool, load func(context.Context, int64) (Note, error)) *Preview {
	return &Preview{prefix: prefix, load: load, cache: cache, draining: draining}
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
	key := p.key(id)
	note, disposition := p.getCached(ctx, key, id)
	if disposition == cacheHit {
		if !allowed() {
			return Note{}, ErrPermission
		}
		return note, nil
	}
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	loaded, err := p.waitForSharedLoad(ctx, key, id, disposition)
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	if !allowed() {
		return Note{}, ErrPermission
	}
	return loaded, err
}

func (p *Preview) waitForSharedLoad(ctx context.Context, key string, id int64, disposition cacheDisposition) (Note, error) {
	p.inFlight.Add(1)
	ch := p.group.DoChan(key, func() (any, error) {
		sharedCtx := context.WithoutCancel(ctx)
		loadCtx, cancel := context.WithTimeout(sharedCtx, sourceTimeout)
		defer cancel()
		load := p.load
		if load == nil {
			load = immutable
		}
		loaded, err := load(loadCtx, id)
		if err != nil {
			return Note{}, err
		}
		if disposition == cacheRefill && !p.isDraining() {
			p.setCached(sharedCtx, key, id, loaded)
		}
		return loaded, nil
	})
	select {
	case <-ctx.Done():
		go func() {
			<-ch
			p.inFlight.Done()
		}()
		return Note{}, ctx.Err()
	case res := <-ch:
		p.inFlight.Done()
		if res.Err != nil {
			return Note{}, res.Err
		}
		loaded, ok := res.Val.(Note)
		if !ok {
			return Note{}, ErrUnavailable
		}
		return loaded, nil
	}
}

func (p *Preview) getCached(ctx context.Context, key string, id int64) (Note, cacheDisposition) {
	if p.cache == nil {
		return Note{}, cacheBypass
	}
	getCtx, cancel := context.WithTimeout(ctx, getTimeout)
	defer cancel()
	raw, err := p.cache.Get(getCtx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return Note{}, cacheRefill
	}
	if err != nil {
		return Note{}, cacheBypass
	}
	var cached displayNote
	if json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) == nil &&
		cached.ID == id && cached.Revision > 0 && title.Valid(cached.Title) {
		return Note{Title: cached.Title, Revision: cached.Revision}, cacheHit
	}
	return Note{}, cacheRefill
}

func (p *Preview) setCached(ctx context.Context, key string, id int64, note Note) {
	raw, err := json.Marshal(displayNote{ID: id, Title: note.Title, Revision: note.Revision})
	if err != nil {
		return
	}
	setCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	_ = p.cache.Set(setCtx, key, raw, displayTTL).Err()
}

func (p *Preview) Invalidate(ctx context.Context, id int64, changed bool) {
	if p == nil || !changed || p.cache == nil || p.isDraining() {
		return
	}
	delCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	_ = p.cache.Del(delCtx, p.key(id)).Err()
}
