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
	Cursor      Cursor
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
}

type Reconciler struct {
	pool     *pgxpool.Pool
	prepared *Prepared
	policy   Policy
}

type pageStep struct {
	after    s3store.Version
	complete bool
}

type scanError string

func (e scanError) Error() string     { return string(e) }
func (e scanError) JobReason() string { return string(e) }

const (
	errDB            scanError = "version_database_failure"
	errList          scanError = "version_list_failure"
	errHead          scanError = "version_head_failure"
	ErrDeleteUnknown scanError = "version_delete_unknown"
)

func failure(ctx context.Context, err error, stage scanError) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return postgres.ErrCommitUnknown
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return ctx.Err()
	}
	return stage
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
		return result, failure(ctx, err, errDB)
	}
	result.Expiry = expiry
	var revision int64
	var pos s3store.Version
	table := w.policy.Cursor.table()
	err = w.pool.QueryRow(ctx, `SELECT revision,
 COALESCE(CASE WHEN deleting=$1 THEN key_marker END,''),
 COALESCE(CASE WHEN deleting=$1 THEN version_marker END,''),
 CASE WHEN deleting=$1 THEN completed_at END
 FROM `+table+` WHERE singleton`, w.prepared.deleting).Scan(&revision, &pos.Key, &pos.VersionID, &result.LastComplete)
	if err != nil {
		return result, failure(ctx, err, errDB)
	}
	end, _ := ctx.Deadline()
	for range pages {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if time.Until(end) < w.prepared.step {
			if result.Pages == 0 {
				return result, context.DeadlineExceeded
			}
			break
		}
		step, err := w.page(ctx, pos, &result)
		if err != nil {
			return result, err
		}
		err = w.saveCursor(ctx, revision, step, &result.LastComplete)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			return result, errDB
		}
		result.Pages++
		result.Complete = step.complete
		if step.complete {
			break
		}
		revision++
		pos = step.after
	}
	return result, nil
}

func (w *Reconciler) saveCursor(ctx context.Context, revision int64, step pageStep, lastComplete **time.Time) error {
	var key, id *string
	if !step.complete && step.after.Key != "" {
		key, id = &step.after.Key, &step.after.VersionID
	}
	write, stop := context.WithTimeout(ctx, dbTime)
	defer stop()
	return w.pool.QueryRow(write, `UPDATE `+w.policy.Cursor.table()+` SET revision=revision+1,
 key_marker=$2,version_marker=$3,deleting=$4,
 completed_at=CASE WHEN $5 THEN clock_timestamp() WHEN deleting=$4 THEN completed_at END
 WHERE singleton AND revision=$1 RETURNING completed_at`, revision, key, id, w.prepared.deleting, step.complete).Scan(lastComplete)
}

func (w *Reconciler) page(ctx context.Context, pos s3store.Version, result *Report) (pageStep, error) {
	page, err := w.prepared.store.ListVersion(ctx, w.policy.Prefix, pos)
	if err != nil {
		return pageStep{}, failure(ctx, err, errList)
	}
	next := pageStep{complete: true}
	v := page.Version
	if page.More {
		next = pageStep{after: v}
	}
	if v == (s3store.Version{}) {
		return next, nil
	}
	if page.DeleteMarker || !v.Valid() {
		result.Discrepancies++
		return next, nil
	}
	query, stop := context.WithTimeout(ctx, dbTime)
	state, err := w.policy.State(query, v.Key)
	stop()
	if err != nil {
		return pageStep{}, failure(ctx, err, errDB)
	}
	switch state.status {
	case active:
		return next, nil
	case expired:
	case pinned:
		if state.version == v.VersionID {
			return next, nil
		}
		if !s3store.ValidVersionID(state.version) {
			result.Discrepancies++
			return next, nil
		}
		present, err := w.prepared.store.HasVersion(ctx, s3store.Version{Key: v.Key, VersionID: state.version})
		if err != nil {
			return pageStep{}, failure(ctx, err, errHead)
		}
		if !present {
			result.Discrepancies++
			return next, nil
		}
	default:
		result.Discrepancies++
		return next, nil
	}
	result.Candidates = append(result.Candidates, v)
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
	return pageStep{after: pos}, nil
}
