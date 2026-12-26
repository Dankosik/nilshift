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
	"example.com/backend/internal/platform/s3store"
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
	S3                    s3store.Config `yaml:"S3"`
	AcceptUploads         bool           `yaml:"AcceptUploads"`
	UploadLifetimeSeconds int32          `yaml:"UploadLifetimeSeconds"`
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
		StartupTimeout: 3 * time.Second, WriteReserve: writeTimeout + budget.CallerReserve,
	}
}

type server struct {
	files         *s3store.Store
	db            postgres.Operation
	writes, reads *web.ActorPolicy[identity.Access]
	acceptUploads bool
	lifetime      time.Duration
	maxBytes      int64
}

func Mount(mux *http.ServeMux, pool *pgxpool.Pool, c Config, scope *proc.Scope) (bearerapi.Checks, error) {
	files, err := s3store.New(c.S3)
	if err != nil {
		return bearerapi.Checks{}, errors.Join(bearerapi.ErrConfig, err)
	}
	if err := scope.OnClose(files.CloseIdleConnections); err != nil {
		files.CloseIdleConnections()
		return bearerapi.Checks{}, err
	}
	s := &server{
		files: files,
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
		api.OperationConfirmUpload:      s.writes.Route(),
		api.OperationPutUploadContent:   s.writes.Route(),
		api.OperationDownloadAttachment: s.reads.Route(),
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
	var p api.Problem
	switch {
	case errors.Is(err, errUploadExpired):
		p = api.Problem{Status: http.StatusGone, Code: string(api.KnownProblemCodeUploadExpired), Title: "Upload expired"}
	case errors.Is(err, errContentMismatch):
		p = api.Problem{Status: http.StatusUnprocessableEntity, Code: string(api.KnownProblemCodeContentMismatch), Title: "Content does not match the upload"}
	default:
		web.Error(w, err)
		return
	}
	body, marshalErr := json.Marshal(p)
	if marshalErr != nil {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(int(p.Status))
	_, _ = w.Write(body)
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
 AND (SELECT bool_and(has_column_privilege('app.attachment_upload',col,'UPDATE'))
 FROM unnest(ARRAY['state','confirmed_at','version_id','size','sha256']) AS col)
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
