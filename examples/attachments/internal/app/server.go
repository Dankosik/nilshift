package app

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

const (
	accessScope = "attachments.access"
	readTimeout = 450 * time.Millisecond
)

type Config struct {
	bearerapi.Config      `yaml:",inline"`
	S3                    s3store.Config `yaml:"S3"`
	AcceptUploads         bool           `yaml:"AcceptUploads"`
	NewUploadBytes        int64          `yaml:"NewUploadBytes"`
	UploadLifetimeSeconds int32          `yaml:"UploadLifetimeSeconds"`
}

func (c Config) Validate() error {
	if c.NewUploadBytes <= 0 || c.NewUploadBytes > min(c.MaxBytes, 1<<20) {
		return bearerapi.ErrConfig.Field("NewUploadBytes", configerr.Conflict)
	}
	if c.UploadLifetimeSeconds <= 0 {
		return bearerapi.ErrConfig.Field("UploadLifetimeSeconds", configerr.OutOfRange)
	}
	return nil
}

func uploadBudget() postgres.WriteBudget {
	b := postgres.DefaultWriteBudget()
	b.MinimumRequest = b.FullReserve()
	return b
}

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "attachments", ServiceName: "attachments", Scope: accessScope,
		StartupTimeout: 3 * time.Second, Writes: []postgres.WriteBudget{uploadBudget()},
	}
}

type server struct {
	files                    *fileflow.Files
	upload                   fileflow.Handler[identity.Access]
	db                       postgres.Operation
	writes, reads            *web.ActorPolicy[identity.Access]
	acceptUploads            bool
	lifetime                 time.Duration
	maxBytes, newUploadBytes int64
}

func Prepare(c Config, scope *proc.Scope) (bearerapi.Mount[Config], error) {
	files, err := fileflow.Attach(scope, c.S3, fileflow.Limits{PutBytes: min(c.MaxBytes, 1<<20), ReadBytes: 1 << 20, BindReserve: uploadBudget().Reserve()})
	if err != nil {
		return nil, errors.Join(bearerapi.ErrConfig, err)
	}
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c Config, _ *proc.Scope) (bearerapi.Checks, error) {
		s := &server{
			files:  files,
			db:     uploadBudget().Operation(postgres.Observer{Pool: pool, Message: "attachments postgres", MapError: mapError}),
			writes: policy(accessScope, "uploads.write"), reads: policy(accessScope),
			acceptUploads: c.AcceptUploads, lifetime: time.Duration(c.UploadLifetimeSeconds) * time.Second,
			maxBytes: c.MaxBytes, newUploadBytes: c.NewUploadBytes,
		}
		s.upload = fileflow.Upload(files, s.uploadTarget, s.finishUpload, fileProblem)
		routes := api.ServerInterfaceWrapper{Handler: s, ErrorHandlerFunc: web.BindingError}
		web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{
			api.OperationCreateUpload: s.writes.Route(), api.OperationGetUpload: s.reads.Route(),
			api.OperationConfirmUpload:      s.writes.Route(),
			api.OperationPutUploadContent:   s.writes.Route(),
			api.OperationDownloadAttachment: s.reads.Route(),
		})
		return bearerapi.Checks{Schema: s.schema, Access: s.access}, nil
	}, nil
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
