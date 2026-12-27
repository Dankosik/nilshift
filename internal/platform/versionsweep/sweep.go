package versionsweep

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/s3store"
)

type State struct {
	status  status
	version string
}
type status uint8

const (
	active status = iota + 1
	expired
	pinned
)

func Active() State          { return State{status: active} }
func Expired() State         { return State{status: expired} }
func Pinned(id string) State { return State{status: pinned, version: id} }

type Policy struct {
	CursorTable CursorTable
	Prefix      string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	ExpireTx    func(context.Context, pgx.Tx, int) (Expiry, error)
	State       func(context.Context, string) (State, error)
}

type Expiry struct {
	Expired          int64
	OldestDueSeconds float64
}

type Report struct {
	Expiry
	Candidates                    []s3store.Version
	Discrepancies, Deleted, Pages int
	Complete                      bool
	LastComplete                  *time.Time
	DatabaseStage                 DatabaseStage
}

type DatabaseStage string

const (
	expireStage      DatabaseStage = "expire"
	loadCursorStage  DatabaseStage = "load_cursor"
	lookupStateStage DatabaseStage = "lookup_state"
	saveCursorStage  DatabaseStage = "save_cursor"
)

func (r *Report) recordDatabaseStage(stage DatabaseStage, err error) {
	if errors.Is(err, errDB) {
		r.DatabaseStage = stage
	}
}

type Reconciler struct {
	pool     *pgxpool.Pool
	prepared *Prepared
	policy   Policy
}

type pageAction uint8

const (
	advance pageAction = iota + 1
	relist
	complete
)

type pageStep struct {
	action  pageAction
	version s3store.Version
}

type disposition uint8

const (
	retain disposition = iota
	discrepancy
	deleteCandidate
)

type scanError string

func (e scanError) Error() string     { return string(e) }
func (e scanError) JobReason() string { return string(e) }

const (
	errDB            scanError = "version_database_failure"
	errList          scanError = "version_list_failure"
	errHead          scanError = "version_head_failure"
	ErrDeleteUnknown scanError = "version_delete_unknown"
)

func failure(ctx context.Context, err error, reason scanError) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return postgres.ErrCommitUnknown
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return ctx.Err()
	}
	return reason
}

func (w *Reconciler) Run(ctx context.Context, pages int) (Report, error) {
	var result Report
	if w == nil || w.prepared == nil || pages < 1 {
		return result, jobs.ErrConfig
	}
	ctx, cancel := context.WithTimeout(ctx, jobs.DefaultJobTimeout)
	defer cancel()
	var expiry Expiry
	err := postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		expiry, err = w.policy.ExpireTx(ctx, tx, 100)
		return err
	})
	if err != nil {
		err = failure(ctx, err, errDB)
		if errors.Is(err, errDB) || errors.Is(err, postgres.ErrCommitUnknown) {
			result.DatabaseStage = expireStage
		}
		return result, err
	}
	result.Expiry = expiry
	position, err := w.loadCursor(ctx)
	result.LastComplete = position.completedAt
	if err != nil {
		err = failure(ctx, err, errDB)
		result.recordDatabaseStage(loadCursorStage, err)
		return result, err
	}
	end, _ := ctx.Deadline()
	for range pages {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if time.Until(end) < w.prepared.pageBudget {
			if result.Pages == 0 {
				return result, context.DeadlineExceeded
			}
			break
		}
		step, err := w.page(ctx, position.after, &result)
		if err != nil {
			return result, err
		}
		position, err = w.saveCursor(ctx, position, step)
		result.LastComplete = position.completedAt
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			result.DatabaseStage = saveCursorStage
			return result, errDB
		}
		result.Pages++
		result.Complete = step.action == complete
		if result.Complete {
			break
		}
	}
	return result, nil
}

const (
	dbTime                   = 500 * time.Millisecond
	pageRequests             = 3
	pageStateAndCursorBudget = 2 * dbTime
)

func pageBudget(requestTimeout time.Duration) time.Duration {
	return pageRequests*requestTimeout + pageStateAndCursorBudget
}

func (w *Reconciler) page(ctx context.Context, pos s3store.Version, result *Report) (pageStep, error) {
	page, found, err := w.prepared.store.ListVersion(ctx, w.policy.Prefix, pos)
	if err != nil {
		return pageStep{}, failure(ctx, err, errList)
	}
	if !found {
		return pageStep{action: complete}, nil
	}
	next := pageStep{action: complete}
	v := page.Version
	if page.More {
		next = pageStep{action: advance, version: v}
	}
	if page.DeleteMarker || !v.Valid() {
		result.Discrepancies++
		return next, nil
	}
	classification, err := w.classifyVersion(ctx, v)
	if err != nil {
		result.recordDatabaseStage(lookupStateStage, err)
		return pageStep{}, err
	}
	switch classification {
	case retain:
		return next, nil
	case deleteCandidate:
		result.Candidates = append(result.Candidates, v)
	default:
		result.Discrepancies++
		return next, nil
	}
	if !w.prepared.deleting {
		return next, nil
	}
	if err := ctx.Err(); err != nil {
		return pageStep{}, err
	}
	if err := w.prepared.store.DeleteVersion(ctx, v); err != nil {
		return pageStep{}, ErrDeleteUnknown
	}
	result.Deleted++
	return pageStep{action: relist}, nil
}

func (w *Reconciler) classifyVersion(ctx context.Context, v s3store.Version) (disposition, error) {
	query, stop := context.WithTimeout(ctx, dbTime)
	state, err := w.policy.State(query, v.Key)
	stop()
	if err != nil {
		return retain, failure(ctx, err, errDB)
	}
	switch state.status {
	case active:
		return retain, nil
	case expired:
		return deleteCandidate, nil
	case pinned:
		if state.version == v.VersionID {
			return retain, nil
		}
		if !s3store.ValidVersionID(state.version) {
			return discrepancy, nil
		}
		present, err := w.prepared.store.HasVersion(ctx, s3store.Version{Key: v.Key, VersionID: state.version})
		if err != nil {
			return retain, failure(ctx, err, errHead)
		}
		if !present {
			return discrepancy, nil
		}
		return deleteCandidate, nil
	default:
		return discrepancy, nil
	}
}
