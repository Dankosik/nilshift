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
	tracker             Tracker
	sender              *resend.Client
}

func (l Local) Main(owner, configFile string) {
	jobs.Command[Config]{
		Owner: owner, ConfigFile: configFile,
		Postgres:  func(c *Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
		Prepare:   l.prepare, Assemble: l.assemble,
	}.Main()
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, c Config) error {
	return jobs.RunWithPool(ctx, pool, func(startup context.Context, life *proc.Scope) (*jobs.Registry, error) {
		if err := l.prepare(startup, &c, life); err != nil {
			return nil, err
		}
		return l.assemble(startup, pool, c, life)
	})
}

func (l Local) prepare(_ context.Context, c *Config, life *proc.Scope) error {
	if l.CheckAccess == nil || l.PrepareTx == nil {
		return jobs.ErrRegistry
	}
	recipients, err := c.Source.Open()
	if err != nil {
		if issue := resendhook.RecipientKeyFileConfigError(err, jobs.ErrConfig); issue != nil {
			return issue
		}
		return jobs.ErrConfig
	}
	c.sender, err = c.Prepare(life)
	if err != nil {
		return err
	}
	if c.LookupAPIKeyFile == "" {
		return jobs.ErrConfig.Field("LookupAPIKeyFile", configerr.Required)
	}
	if c.LookupAPIKeyFile == c.Mail.APIKeyFile {
		return jobs.ErrConfig.Field("LookupAPIKeyFile", configerr.Conflict)
	}
	lookup := resendworker.Config{Mail: c.Mail}
	lookup.Mail.APIKeyFile = c.LookupAPIKeyFile
	if c.LookupBaseURL != "" {
		lookup.Mail.BaseURL = c.LookupBaseURL
		lookup.Mail.CAFile = c.LookupCAFile
	} else if c.LookupCAFile != "" {
		return jobs.ErrConfig.Field("LookupCAFile", configerr.Conflict)
	}
	reader, err := lookup.Prepare(life)
	if err != nil {
		return err
	}
	c.tracker = Tracker{Recipients: recipients, Retrieve: reader.Retrieve}
	return nil
}

func (l Local) assemble(ctx context.Context, pool *pgxpool.Pool, c Config, life *proc.Scope) (*jobs.Registry, error) {
	local := c.tracker.Outgoing(l, c.sender)
	local.Register = func(_ context.Context, r *jobs.Registry, count int) error {
		jobs.Register(r, ingest.Queue, count, &subscriber{pool: pool, tracker: c.tracker})
		return life.Require(func(check context.Context) error {
			return jobs.CheckAccessFor(check, pool, "webhook_ingest", "SELECT "+schema.WorkerAccessSQL)
		})
	}
	return local.Assemble(ctx, pool, c.sender, c.MaxWorkers, c.sender.Timeout(), life)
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
	if prepErr != nil && !errors.Is(prepErr, ErrProjection) {
		return prepErr
	}
	return ingest.RunAttempt(ctx, s.pool, job, func(tx pgx.Tx) (ingest.Decision, error) {
		if errors.Is(prepErr, ErrProjection) {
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
