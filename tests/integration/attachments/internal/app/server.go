package app

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/files/fileflow"
	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/attachments/internal/api"
)

const (
	accessScope = "attachments.access"
	readTimeout = 450 * time.Millisecond
)

type Config struct {
	bearerapi.Config      `yaml:",inline"`
	S3                    s3store.Config `yaml:"S3"`
	AcceptUploads         *bool          `yaml:"AcceptUploads"`
	NewUploadBytes        int64          `yaml:"NewUploadBytes"`
	UploadLifetimeSeconds int32          `yaml:"UploadLifetimeSeconds"`
}

func (c Config) Validate() error {
	if c.AcceptUploads == nil {
		return bearerapi.ErrConfig.Field("AcceptUploads", configerr.Required)
	}
	if c.NewUploadBytes <= 0 || c.NewUploadBytes > c.limits().PutBytes {
		return bearerapi.ErrConfig.Field("NewUploadBytes", configerr.Conflict)
	}
	if c.UploadLifetimeSeconds <= 0 {
		return bearerapi.ErrConfig.Field("UploadLifetimeSeconds", configerr.OutOfRange)
	}
	if err := c.limits().Validate(c.Server, postgres.DefaultWriteBudget().Write); err != nil {
		return errors.Join(bearerapi.ErrConfig, err)
	}
	return nil
}

func (c Config) limits() fileflow.Limits {
	return fileflow.Limits{PutBytes: min(c.MaxBytes, 1<<20), ReadBytes: 1 << 20}
}

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "attachments", ServiceName: "attachments", Scope: accessScope,
		StartupTimeout: 3 * time.Second, Writes: []postgres.WriteBudget{postgres.DefaultWriteBudget()},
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

func Prepare(c Config, scope *proc.Scope) (bearerapi.BuildAPI, error) {
	write := postgres.DefaultWriteBudget()
	files, err := fileflow.Attach(scope, c.S3, c.Server, write.Write, c.limits())
	if err != nil {
		return nil, errors.Join(bearerapi.ErrConfig, err)
	}
	return func(pool *pgxpool.Pool) (bearerapi.API, error) {
		s := &server{
			files:  files,
			db:     write.Operation(postgres.Observer{Pool: pool, Message: "attachments postgres", MapError: mapError}),
			writes: bearer.AccessPolicy(problem, accessScope, "uploads.write"), reads: bearer.AccessPolicy(problem, accessScope),
			acceptUploads: *c.AcceptUploads, lifetime: time.Duration(c.UploadLifetimeSeconds) * time.Second,
			maxBytes: c.MaxBytes, newUploadBytes: c.NewUploadBytes,
		}
		upload, err := fileflow.Upload(files, s.uploadTarget, s.finishUpload, fileProblem)
		if err != nil {
			return bearerapi.API{}, err
		}
		s.upload = upload
		routes := web.Routes{Register: api.Register(s), Policies: map[string]web.RoutePolicy{
			api.OperationCreateUpload: s.writes.Route(), api.OperationGetUpload: s.reads.Route(),
			api.OperationConfirmUpload:      s.writes.Route(),
			api.OperationPutUploadContent:   s.writes.Route(),
			api.OperationDownloadAttachment: s.reads.Route(),
		}}
		return bearerapi.API{Routes: []web.Routes{routes}, Schema: s.schema, Access: s.access}, nil
	}, nil
}

func (s *server) schema(ctx context.Context) error {
	if err := command.CheckSchema(ctx, s.db.Pool); err != nil {
		return err
	}
	return s.db.CheckAccess(ctx, "schema", `SELECT EXISTS (
 SELECT FROM pg_catalog.pg_trigger WHERE tgrelid='app.attachment_upload'::regclass
 AND tgname='upload_transition' AND tgenabled='O'
 ) AND to_regclass('app.upload_due') IS NOT NULL AND to_regclass('app.cleanup_due') IS NOT NULL`)
}

func (s *server) access(ctx context.Context) error {
	if err := command.CheckAccess(ctx, s.db.Pool); err != nil {
		return err
	}
	return s.db.CheckAccess(ctx, "ready", `SELECT `+postgres.WritableSQL+`
 AND has_table_privilege('app.attachment_upload','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.attachment_upload',col,'UPDATE'))
 FROM unnest(ARRAY['state','confirmed_at']) AS col)
 AND has_column_privilege('app.account','lock_anchor','UPDATE')
 AND has_column_privilege('app.ticket_member','lock_anchor','UPDATE')
 AND NOT EXISTS (`+ticketSQL+` LIMIT 0)
 AND (SELECT bool_and(has_column_privilege('app.attachment_upload',col,'INSERT'))
 FROM unnest(ARRAY['tenant_id','upload_id','ticket_id','created_by','object_key','expected_size',
 'expected_sha256','display_name','created_at','expires_at']) AS col)`, nil, nil, nil)
}
