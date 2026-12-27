package resenddelivery

import (
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/resendhook"
)

type Config struct {
	resendworker.Config `yaml:",inline"`
	Source              resendhook.Source `yaml:"Source"`
	LookupAPIKeyFile    string            `yaml:"LookupAPIKeyFile"`
	LookupBaseURL       string            `yaml:"LookupBaseURL"`
	LookupCAFile        string            `yaml:"LookupCAFile"`
}

func (c Config) lookupConfig() (resend.Config, error) {
	if c.LookupAPIKeyFile == "" {
		return resend.Config{}, jobs.ErrConfig.Field("LookupAPIKeyFile", configerr.Required)
	}
	if c.LookupAPIKeyFile == c.Mail.APIKeyFile {
		return resend.Config{}, jobs.ErrConfig.Field("LookupAPIKeyFile", configerr.Conflict)
	}
	lookup := c.Mail
	lookup.APIKeyFile = c.LookupAPIKeyFile
	if c.LookupBaseURL != "" {
		lookup.BaseURL = c.LookupBaseURL
		lookup.CAFile = c.LookupCAFile
	} else if c.LookupCAFile != "" {
		return resend.Config{}, jobs.ErrConfig.Field("LookupCAFile", configerr.Conflict)
	}
	return lookup, nil
}

func (c Config) lookupClientError(err error) error {
	detail, ok := configerr.Details(err)
	if !ok || !errors.Is(err, resend.ErrConfig) {
		return err
	}
	reason := configerr.Reason(detail.Reason)
	var issue error
	switch {
	case detail.Field == "APIKeyFile":
		issue = resend.ErrConfig.Field("LookupAPIKeyFile", reason)
	case detail.Field == "BaseURL" && c.LookupBaseURL != "":
		issue = resend.ErrConfig.Field("LookupBaseURL", reason)
	case detail.Field == "CAFile" && c.LookupCAFile != "":
		issue = resend.ErrConfig.Field("LookupCAFile", reason)
	default:
		return err
	}
	return configerr.Validation(errors.Join(issue, err))
}

func (l Local) Main(owner, configFile string) {
	jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
		Prepare:   l.prepare,
	}.Main()
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, c Config) error {
	return jobs.RunWithPool(ctx, pool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		assemble, err := l.prepare(startup, c, life)
		if err != nil {
			return nil, err
		}
		return assemble(startup, pool, life)
	})
}

func (l Local) prepare(_ context.Context, c Config, life *proc.Scope) (jobs.Assemble, error) {
	if l.CheckAccess == nil || l.PrepareTx == nil {
		return nil, jobs.ErrRegistry
	}
	recipients, err := c.Source.Open()
	if err != nil {
		if issue := resendhook.RecipientKeyFileConfigError(err, jobs.ErrConfig); issue != nil {
			return nil, issue
		}
		return nil, jobs.ErrConfig
	}
	prepared, err := c.Prepare(life)
	if err != nil {
		return nil, err
	}
	lookup, err := c.lookupConfig()
	if err != nil {
		return nil, err
	}
	reader, err := resendworker.OpenClient(lookup, life)
	if err != nil {
		return nil, c.lookupClientError(err)
	}
	tracker := Tracker{Recipients: recipients, Retrieve: reader.Retrieve}
	return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		return tracker.assembleOutgoing(ctx, pool, life, l, prepared, func(_ context.Context, r *jobs.Registry, count int) error {
			jobs.Register(r, ingest.Queue, count, &subscriber{pool: pool, tracker: tracker})
			return life.Require(func(check context.Context) error {
				return jobs.CheckAccessFor(check, pool, "webhook_ingest", "SELECT "+schema.WorkerAccessSQL)
			})
		})
	}, nil
}

func (t Tracker) assembleOutgoing(
	ctx context.Context, pool *pgxpool.Pool, life *proc.Scope, source Local,
	prepared resendworker.Prepared, register func(context.Context, *jobs.Registry, int) error,
) (*jobs.Registry, error) {
	sender := prepared.Sender
	local := t.Outgoing(source, sender)
	local.Register = register
	return local.Assemble(ctx, pool, sender, prepared.WorkerCount, sender.Timeout(), life)
}

type subscriber struct {
	river.WorkerDefaults[ingest.Args]
	pool    *pgxpool.Pool
	tracker Tracker
}

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

var (
	ErrProjection = errors.New("unsupported_delivery_projection")
	errWaiting    = reasonError("delivery_evidence_pending")
)

func prepareEvent(ctx context.Context, pool *pgxpool.Pool, tracker Tracker, receipt ingest.Receipt, mode BindingMode) (Observation, error) {
	var notice resendhook.Delivery
	if receipt.Type != resendhook.Delivered || receipt.Version != resendhook.ProjectionVersion ||
		json.Unmarshal(receipt.Projection, &notice) != nil {
		return Observation{}, ErrProjection
	}
	return tracker.Prepare(ctx, pool, receipt.SourceID, notice, mode)
}

func (s *subscriber) Work(ctx context.Context, job *river.Job[ingest.Args]) error {
	receipt, err := ingest.LoadForAttempt(ctx, s.pool, job)
	if err != nil {
		return err
	}
	mode := AwaitBinding
	if job.Attempt > 1 {
		mode = VerifyMissingBinding
	}
	observation, prepErr := prepareEvent(ctx, s.pool, s.tracker, receipt, mode)
	unsupportedProjection := errors.Is(prepErr, ErrProjection)
	if prepErr != nil && !unsupportedProjection {
		return prepErr
	}
	return ingest.RunAttempt(ctx, s.pool, job, func(tx pgx.Tx) (ingest.Decision, error) {
		if unsupportedProjection {
			return ingest.Blocked(ErrProjection.Error(), ""), nil
		}
		d, err := observation.Apply(ctx, tx)
		if err != nil {
			return ingest.Decision{}, err
		}
		switch d.Outcome {
		case Applied, AlreadyApplied:
			return ingest.Completed(string(d.Outcome), d.DeliveryID), nil
		case Waiting:
			if job.Attempt < job.MaxAttempts {
				return ingest.RetryAfterCommit(errWaiting), nil
			}
		case Blocked:
		default:
			return ingest.Decision{}, errors.New("invalid_delivery_decision")
		}
		return ingest.Blocked(d.Reason, d.DeliveryID), nil
	})
}
