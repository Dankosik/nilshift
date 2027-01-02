// Package runner provides the managed process runner for JetStream inbox
// subscribers, owning config loading, PostgreSQL and JetStream startup,
// readiness probing, and ordered drain on shutdown.
package runner

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/inbox/consume"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

const defaultStartupTimeout = worker.StartupTimeout

var (
	// ErrConfig categorizes invalid subscriber configuration fields.
	ErrConfig = inbox.ErrConfig
	// ErrAccess indicates missing required PostgreSQL inbox or handler privileges.
	ErrAccess = inbox.ErrAccess

	errStartup = errors.New("subscriber_startup_failed")
)

// Config holds the YAML configuration for a managed inbox subscriber process.
type Config struct {
	Postgres        postgres.Config   `yaml:"Postgres"`
	JetStream       jetstream.Config  `yaml:"JetStream"`
	LogicalConsumer string            `yaml:"LogicalConsumer"`
	Durable         string            `yaml:"Durable"`
	Generation      string            `yaml:"Generation"`
	Telemetry       *telemetry.Config `yaml:"Telemetry"`
}

// Validate checks that LogicalConsumer, Durable, and Generation are valid
// subscription names.
func (c Config) Validate() error {
	switch {
	case !inbox.ValidSubscriptionName(c.LogicalConsumer):
		return ErrConfig.Field("LogicalConsumer", configerr.Invalid)
	case !inbox.ValidSubscriptionName(c.Durable):
		return ErrConfig.Field("Durable", configerr.Invalid)
	case !inbox.ValidSubscriptionName(c.Generation):
		return ErrConfig.Field("Generation", configerr.Invalid)
	}
	return nil
}

// Subscriber describes a managed inbox subscriber executable.
type Subscriber struct {
	Owner       string
	ServiceName string
	Stream      string
	Subject     string
	// CheckAccess verifies product-specific database privileges on startup and readiness probes.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// Apply constructs the inbox.Handler bound to the configured LogicalConsumer.
	Apply func(logicalConsumer string) (inbox.Handler, error)
	// BeforeIntake optionally runs startup checks or hooks before message intake begins.
	BeforeIntake worker.BeforeIntake
}

// Fixed adapts a prebuilt inbox.Handler for Subscriber.Apply.
func Fixed(handler inbox.Handler) func(string) (inbox.Handler, error) {
	return func(string) (inbox.Handler, error) { return handler, nil }
}

// Main runs the subscriber process CLI using defaultConfig and exits with the
// resulting process code.
func (s Subscriber) Main(defaultConfig string) {
	service.Main(func(ctx context.Context, args []string, stderr io.Writer) int {
		return s.execute(ctx, execEnv{
			defaultConfig: defaultConfig,
			args:          args,
			run:           s.Run,
			stderr:        stderr,
		})
	})
}

// Run validates s and cfg, opens PostgreSQL and JetStream under the worker
// startup timeout, binds the durable pull consumer, publishes readiness once
// the pull iterator opens, and drains cleanly on context cancellation.
func (s Subscriber) Run(ctx context.Context, cfg Config) error {
	return s.run(ctx, cfg, defaultStartupTimeout)
}

func (s Subscriber) run(ctx context.Context, cfg Config, startupTimeout time.Duration) error {
	if err := s.validate(); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	handler, err := s.Apply(cfg.LogicalConsumer)
	if err != nil {
		return err
	}
	if !handler.Valid() {
		return configerr.ErrAssembly
	}
	if handler.Consumer() != cfg.LogicalConsumer {
		return ErrConfig.Field("LogicalConsumer", configerr.Conflict)
	}
	return worker.RunManaged(ctx, worker.Options{
		Owner:          s.Owner,
		ServiceName:    s.ServiceName,
		Postgres:       cfg.Postgres,
		Telemetry:      cfg.Telemetry,
		StartupTimeout: startupTimeout,
	}, func(context.Context, *proc.Scope) (worker.Assemble, error) {
		return func(startup context.Context, pool *pgxpool.Pool, _ *proc.Scope) (worker.Launch, error) {
			return func(runCtx context.Context, started func()) error {
				return s.serve(runCtx, startup, pool, cfg, handler, started)
			}, nil
		}, nil
	})
}

func (s Subscriber) serve(runCtx, startup context.Context, pool *pgxpool.Pool, cfg Config, handler inbox.Handler, started func()) (runErr error) {
	subscriber, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	if err := s.CheckAccess(startup, pool); err != nil {
		return classifyAccessError(runCtx, startup, err)
	}
	client, err := jetstream.Open(startup, cfg.JetStream)
	if err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	defer func() {
		if !errors.Is(runErr, worker.ErrDrainTimeout) {
			runErr = client.DrainAfterRun(runCtx, runErr)
		}
	}()
	consumer, err := client.Bind(startup, jetstream.ConsumerSpec{
		Stream:        s.Stream,
		Durable:       cfg.Durable,
		Subject:       s.Subject,
		HandlerBudget: inbox.HandlerBudget,
	})
	if err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	signal := worker.NewReadiness(runCtx)
	defer func() {
		select {
		case <-signal.Close():
		case <-time.After(time.Second):
			runErr = errors.Join(runErr, worker.ErrDrainTimeout)
		}
	}()
	if s.BeforeIntake != nil && startup.Err() == nil {
		if err := s.BeforeIntake(startup, signal.Ready); err != nil {
			return classifyStartupError(runCtx, startup, err)
		}
	}
	if err := startup.Err(); err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	subscriber.OnIteratorOpen = func() (func(), error) {
		if err := startup.Err(); err != nil {
			return nil, classifyStartupError(runCtx, startup, err)
		}
		if !client.Conn.IsConnected() {
			return nil, jetstream.ErrUnavailable
		}
		started()
		signal.Start(func(probe context.Context) bool {
			return client.Ready() && inbox.CheckInboxAccess(probe, pool) == nil &&
				s.CheckAccess(probe, pool) == nil &&
				client.Ready()
		})
		slog.InfoContext(runCtx, s.logPrefix()+"_ready")
		return func() { signal.Close() }, nil
	}
	return subscriber.Run(runCtx, consumer, cfg.LogicalConsumer, cfg.Generation, handler)
}

func classifyAccessError(ctx, startup context.Context, err error) error {
	if postgres.IsRequiredAccessFailure(err) {
		err = ErrAccess
	}
	return classifyStartupError(ctx, startup, err)
}

func classifyStartupError(ctx, startup context.Context, err error) error {
	if ctx.Err() != nil {
		return proc.CheckStartup(ctx, err)
	}
	if errors.Is(err, jetstream.ErrConfig) ||
		errors.Is(err, jetstream.ErrPermission) ||
		errors.Is(err, jetstream.ErrConsumer) ||
		errors.Is(err, jetstream.ErrUnavailable) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errStartup
	}
	if startup.Err() != nil {
		return errors.Join(err, errStartup)
	}
	return err
}

func (s Subscriber) reason(err error) string {
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	switch {
	case errors.Is(err, ErrAccess), postgres.IsRequiredAccessFailure(err):
		return ErrAccess.Error()
	case errors.Is(err, jetstream.ErrConsumer):
		return jetstream.ErrConsumer.Error()
	case errors.Is(err, jetstream.ErrPermission):
		return jetstream.ErrPermission.Error()
	case errors.Is(err, jetstream.ErrUnavailable):
		return jetstream.ErrUnavailable.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	case errors.Is(err, errStartup), errors.Is(err, worker.ErrStartup):
		return s.logPrefix() + "_failed"
	case errors.Is(err, worker.ErrDrainTimeout):
		return "subscriber_drain_timeout"
	case errors.Is(err, jetstream.ErrDrain):
		return jetstream.ErrDrain.Error()
	case errors.Is(err, proc.ErrCleanupTimeout):
		return proc.ErrCleanupTimeout.Error()
	case errors.Is(err, inbox.ErrPull):
		return "inbox_pull_failed"
	case errors.Is(err, inbox.ErrFetch):
		return "inbox_fetch_failed"
	case errors.Is(err, inbox.ErrMetadataMismatch):
		return "inbox_metadata_mismatch"
	default:
		return s.logPrefix() + "_failed"
	}
}

type execEnv struct {
	defaultConfig string
	args          []string
	run           func(context.Context, Config) error
	stderr        io.Writer
}

func (s Subscriber) execute(ctx context.Context, env execEnv) int {
	noticeDone := make(chan struct{})
	stopNotice := context.AfterFunc(ctx, func() {
		defer close(noticeDone)
		slog.Info(s.logPrefix() + "_stopping")
	})
	err := s.runCommand(ctx, env)
	if ctx.Err() != nil || !stopNotice() {
		<-noticeDone
	}
	if err != nil {
		return worker.ReportFailure(env.stderr, worker.CommandLabel(s.ServiceName, "subscriber"), err, s.reason)
	}
	slog.InfoContext(ctx, s.logPrefix()+"_drained")
	return 0
}

func (s Subscriber) runCommand(ctx context.Context, env execEnv) error {
	if err := s.validate(); err != nil {
		return err
	}
	cfg, err := worker.LoadConfig[Config](ctx, env.defaultConfig, env.args)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return env.run(ctx, cfg)
}

func (s Subscriber) validate() error {
	if !worker.ValidIdentity(s.Owner, s.ServiceName) ||
		s.Stream == "" || strings.TrimSpace(s.Stream) != s.Stream ||
		s.Subject == "" || strings.TrimSpace(s.Subject) != s.Subject ||
		s.CheckAccess == nil || s.Apply == nil {
		return configerr.ErrAssembly
	}
	return nil
}

func (s Subscriber) logPrefix() string {
	if !telemetry.ValidServiceName(s.ServiceName) {
		return "subscriber"
	}
	return strings.ReplaceAll(s.ServiceName, "-", "_")
}
