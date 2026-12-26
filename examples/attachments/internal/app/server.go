package app

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web"
)

const (
	accessScope   = "attachments.access"
	commitReserve = 550 * time.Millisecond
	writeTimeout  = 1350 * time.Millisecond
	readTimeout   = 450 * time.Millisecond
)

type Config struct {
	bearerapi.Config      `yaml:",inline"`
	AcceptUploads         bool  `yaml:"AcceptUploads"`
	UploadLifetimeSeconds int32 `yaml:"UploadLifetimeSeconds"`
}

func (c Config) Validate() error {
	if c.UploadLifetimeSeconds <= 0 {
		return bearerapi.ErrConfig
	}
	return nil
}

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "attachments", ServiceName: "attachments", Scope: accessScope,
		StartupTimeout: 3 * time.Second, WriteReserve: commitReserve + budget.CallerReserve,
	}
}

type server struct {
	db            postgres.Operation
	writes, reads *web.ActorPolicy[identity.Access]
	acceptUploads bool
	lifetime      time.Duration
	maxBytes      int64
}

func Mount(mux *http.ServeMux, pool *pgxpool.Pool, c Config, _ *proc.Scope) (bearerapi.Checks, error) {
	s := &server{
		db: postgres.Operation{
			Observer:       postgres.Observer{Pool: pool, Message: "attachments postgres"},
			AcquireTimeout: 50 * time.Millisecond, SlowAcquireThreshold: 10 * time.Millisecond, CommitReserve: commitReserve,
		},
		writes: policy(accessScope, "uploads.write"), reads: policy(accessScope),
		acceptUploads: c.AcceptUploads, lifetime: time.Duration(c.UploadLifetimeSeconds) * time.Second,
		maxBytes: min(c.MaxBytes, 1<<20),
	}
	routes := api.ServerInterfaceWrapper{Handler: s, ErrorHandlerFunc: web.BindingError}
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		api.OperationCreateUpload: s.writes.Route(), api.OperationGetUpload: s.reads.Route(),
		api.OperationConfirmUpload: s.writes.Route(),
	}))
	return bearerapi.Checks{Schema: s.schema, Access: s.access}, nil
}

func policy(scopes ...string) *web.ActorPolicy[identity.Access] {
	return &web.ActorPolicy[identity.Access]{
		Scopes: scopes,
		Authorize: func(ctx context.Context) (identity.Access, error) {
			caller, ok := identity.Caller(ctx)
			if !ok || !caller.HasAllScopes(scopes) {
				return identity.Access{}, web.StatusError(http.StatusForbidden)
			}
			return caller, nil
		},
		Problem: problem,
	}
}

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	if errors.Is(err, uploadExpired) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusGone)
		_ = json.MarshalWrite(w, api.Problem{
			Status: http.StatusGone, Code: string(api.KnownProblemCodeUploadExpired), Title: "Upload expired",
		})
		return
	}
	web.Error(w, err)
}

func (s *server) schema(ctx context.Context) error {
	return s.db.CheckPredicate(ctx, "schema", `SELECT EXISTS (
 SELECT FROM pg_catalog.pg_trigger WHERE tgrelid='app.attachment_upload'::regclass
 AND tgname='upload_transition' AND tgenabled='O'
 ) AND to_regclass('app.upload_due') IS NOT NULL`)
}

func (s *server) access(ctx context.Context) error {
	if err := idempotency.CheckLookupAccess(ctx, s.db.Pool); err != nil {
		return err
	}
	return s.db.CheckPredicate(ctx, "ready", `SELECT NOT pg_is_in_recovery()
 AND NOT current_setting('transaction_read_only')::boolean
 AND has_table_privilege('app.request_receipt','INSERT')
 AND has_table_privilege('app.attachment_upload','SELECT')
 AND has_column_privilege('app.attachment_upload','state','UPDATE')
 AND has_column_privilege('app.attachment_upload','confirmed_at','UPDATE')
 AND has_column_privilege('app.account','lock_anchor','UPDATE')
 AND has_column_privilege('app.ticket_member','lock_anchor','UPDATE')
 AND NOT EXISTS (
 SELECT FROM pg_catalog.pg_attribute
 WHERE attrelid IN ('app.account'::regclass,'app.ticket_member'::regclass)
 AND attnum>0 AND NOT attisdropped AND attname<>'lock_anchor'
 AND NOT has_column_privilege(attrelid,attnum,'SELECT'))
 AND (SELECT bool_and(has_column_privilege('app.attachment_upload',col,'INSERT'))
 FROM unnest(ARRAY['tenant_id','upload_id','ticket_id','created_by','object_key','expected_size',
 'expected_sha256','display_name','created_at','expires_at']) AS col)`)
}
