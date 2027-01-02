package shipping

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

type filter struct {
	Warehouse string `json:"warehouse"`
	Day       string `json:"day"`
}

var statements = exportjob.Profile[filter]{
	Queue: "statements", IntentVersion: 7, MaxResultBytes: 512 << 10, ResultTTL: 12 * time.Hour,
	Validate: func(f filter) bool {
		_, err := time.Parse(time.DateOnly, f.Day)
		return err == nil && f.Warehouse != ""
	},
}

func access(ctx context.Context, tx pgx.Tx, a exportjob.Actor, f filter) (exportjob.Access, error) {
	var download bool
	err := tx.QueryRow(ctx, `SELECT download FROM app.warehouse_access
 WHERE tenant_id=$1 AND user_id=$2 AND warehouse=$3 FOR SHARE`, a.TenantID, a.UserID, f.Warehouse).Scan(&download)
	if errors.Is(err, pgx.ErrNoRows) {
		return exportjob.Access{}, nil
	}
	return exportjob.Access{Status: true, Download: download}, err
}

func allowed(ctx context.Context, tx pgx.Tx, a exportjob.Actor, f filter) (bool, error) {
	rights, err := access(ctx, tx, a, f)
	return rights.Download, err
}

func statementCommand() exportjob.Command[filter] {
	return exportjob.Command[filter]{
		Profile: statements, Operation: "shipping.statement", Equal: command.EqualValues[filter],
		LockAccess: func(ctx context.Context, tx pgx.Tx, a exportjob.Actor, f filter) error {
			ok, err := allowed(ctx, tx, a, f)
			if err == nil && !ok {
				return pgx.ErrNoRows
			}
			return err
		},
		AuthorizeReplay: func(ctx context.Context, q idempotency.RowQuerier, a exportjob.Actor, run filter) error {
			var ok bool
			return q.QueryRow(ctx, `SELECT download FROM app.warehouse_access
 WHERE tenant_id=$1 AND user_id=$2 AND warehouse=$3 AND download`, a.TenantID, a.UserID, run.Warehouse).Scan(&ok)
		},
	}
}

func routes(life *proc.Scope, pool *pgxpool.Pool, a exportjob.Actor) (http.Handler, error) {
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool, Message: "statement"})
	start, err := exportjob.AttachCommand(life, db, statementCommand())
	if err != nil {
		return nil, err
	}
	runs, err := exportjob.Open(pool, statements, access)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /statements/{warehouse}/{day}", func(w http.ResponseWriter, r *http.Request) {
		key, err := httpcommand.Key(r.Header)
		f := filter{Warehouse: r.PathValue("warehouse"), Day: r.PathValue("day")}
		if err != nil || !statements.Validate(f) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		id, _, err := start(r.Context(), a, key, f)
		if err != nil {
			commandProblem(r.Context(), w, err)
			return
		}
		w.WriteHeader(exportjob.AcceptedStatus)
		_, _ = io.WriteString(w, id)
	})
	mux.HandleFunc("GET /statements/{id}", func(w http.ResponseWriter, r *http.Request) {
		state, err := runs.Status(r.Context(), a, r.PathValue("id"))
		if err != nil {
			respond(w, err)
			return
		}
		_, _ = fmt.Fprintf(w, "%s %t", state.State, state.CanDownload)
	})
	mux.HandleFunc("GET /statements/{id}/file", func(w http.ResponseWriter, r *http.Request) {
		data, err := runs.File(r.Context(), a, r.PathValue("id"))
		if err != nil {
			respond(w, err)
			return
		}
		_, _ = w.Write(data)
	})
	return mux, nil
}

var commandProblem = pghttp.Problems(respond)

func respond(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		w.WriteHeader(http.StatusNotFound)
	case errors.Is(err, exportjob.ErrExpired):
		w.WriteHeader(http.StatusGone)
	case errors.Is(err, exportjob.ErrNotReady):
		w.WriteHeader(http.StatusConflict)
	default:
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}
