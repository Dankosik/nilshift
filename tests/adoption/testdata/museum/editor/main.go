package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/museum/editor/internal/api"
	"example.org/museum/internal/catalog"
	"example.org/museum/internal/platform/bearerapi"
	"example.org/museum/internal/platform/idempotency"
	"example.org/museum/internal/platform/idempotency/command"
	"example.org/museum/internal/platform/idempotency/httpcommand"
	"example.org/museum/internal/platform/idempotency/pgproblem"
	"example.org/museum/internal/platform/identity/bearer"
	"example.org/museum/internal/platform/mail"
	"example.org/museum/internal/platform/mail/enqueue"
	"example.org/museum/internal/platform/mailjob"
	"example.org/museum/internal/platform/postgres"
	"example.org/museum/internal/platform/proc"
	"example.org/museum/internal/platform/web"
)

const scope = "titles:edit"

var writes = postgres.DefaultWriteBudget()

func main() {
	bearerapi.Main(bearerapi.Options{Owner: "museum", ServiceName: "museum-editor", Scope: scope, StartupTimeout: 5 * time.Second, Writes: []postgres.WriteBudget{writes}}, mount)
}

type editor struct {
	policy web.ActorPolicy[identity.Access]
	limit  int64
	db     postgres.Operation
	notify func(context.Context, pgx.Tx, notice) error
}

func mount(mux *http.ServeMux, pool *pgxpool.Pool, c bearerapi.Config, life *proc.Scope) (bearerapi.Checks, error) {
	notify, err := mailjob.Attach(life, pool, func(n notice, now time.Time) mailenqueue.Spec {
		return mailenqueue.Spec{DeliveryKey: "rename:" + n.change, SourceKind: "exhibition", SourceID: n.exhibition, Template: mail.TemplateRef{Name: "renamed", Version: 1}, SendBy: now.Add(15 * time.Minute)}
	})
	if err != nil {
		return bearerapi.Checks{}, err
	}
	h := &editor{limit: c.MaxBytes, db: writes.Operation(postgres.Observer{Pool: pool, Message: "museum rename"}), notify: notify}
	h.policy = web.ActorPolicy[identity.Access]{Scopes: []string{scope}, Problem: problem, Authorize: func(ctx context.Context) (identity.Access, error) {
		actor, ok := identity.Caller(ctx)
		if !ok || !actor.HasScope(scope) {
			return identity.Access{}, denied
		}
		return actor, nil
	}}
	routes := api.ServerInterfaceWrapper{Handler: h, ErrorHandlerFunc: web.BindingError}
	web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{api.OperationRename: h.policy.Route(), api.OperationCurrent: h.policy.Route()})
	return bearerapi.Checks{
		Schema: func(ctx context.Context) error { return idempotency.CheckLookupAccess(ctx, pool) },
		Access: func(ctx context.Context) error {
			return postgres.CheckAccess(ctx, pool, `SELECT
  has_table_privilege('app.titles','SELECT') AND has_table_privilege('app.editors','SELECT') AND
  has_column_privilege('app.titles','title','UPDATE') AND has_column_privilege('app.titles','revision','UPDATE') AND
  has_function_privilege('app.lock_editor(uuid,uuid,text,text)','EXECUTE') AND
  has_table_privilege('app.request_receipt','INSERT') AND has_table_privilege('app.request_receipt','SELECT')`)
		},
	}, nil
}

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	switch {
	case errors.Is(err, denied), errors.Is(err, pgx.ErrNoRows):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, stale):
		web.VersionConflict(w)
	case errors.Is(err, command.ErrEffectFailed):
		web.DependencyUnavailable(w)
	default:
		web.Error(w, err)
	}
}

func (h *editor) Current(w http.ResponseWriter, r *http.Request, id, locale string) {
	actor, ok := h.policy.RequireActor(w, r)
	if !ok || !web.RequirePathOnly(w, r) {
		return
	}
	if !catalog.ValidTarget(id, locale) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	var title api.Title
	err := h.db.Pool.QueryRow(r.Context(), `SELECT revision,title FROM app.titles JOIN app.editors USING(museum)
 WHERE exhibition=$1 AND locale=$2 AND issuer=$3 AND subject=$4`, id, locale, actor.Issuer, actor.Subject).Scan(&title.Revision, &title.Title)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, title)
}

func (h *editor) Rename(w http.ResponseWriter, r *http.Request, id, locale string, p api.RenameParams) {
	httpcommand.RunJSON(&h.policy, w, r, p.IdempotencyKey, h.limit,
		func(ctx context.Context, actor identity.Access, key string, body api.Title) (saved, error) {
			if r.URL.RawQuery != "" || r.URL.ForceQuery {
				return saved{}, web.StatusError(http.StatusBadRequest)
			}
			return h.rename(ctx, actor, key, intent{id, locale, body.Revision, body.Title})
		}, func(w http.ResponseWriter, s saved) {
			web.JSON(w, http.StatusOK, struct {
				saved
				Href string `json:"href"`
			}{s, "/v1/exhibitions/" + id + "/titles/" + locale})
		})
}
