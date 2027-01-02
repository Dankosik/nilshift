// Package runner provides the managed process runner for JetStream inbox
// subscribers, owning config loading, PostgreSQL and JetStream startup,
// readiness probing, and ordered drain on shutdown.
package runner

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

const readinessDrainTimeout = time.Second

var (
	// ErrConfig categorizes invalid subscriber configuration fields.
	ErrConfig = inbox.ErrConfig
	// ErrAccess indicates missing required PostgreSQL inbox or handler privileges.
	ErrAccess = inbox.ErrAccess
)

// Config holds the base YAML configuration for a managed inbox subscriber
// process. Embed Config in product configuration structs to satisfy Settings.
type Config struct {
	Postgres        postgres.Config   `yaml:"Postgres"`
	JetStream       jetstream.Config  `yaml:"JetStream"`
	LogicalConsumer string            `yaml:"LogicalConsumer"`
	Durable         string            `yaml:"Durable"`
	Generation      string            `yaml:"Generation"`
	Telemetry       *telemetry.Config `yaml:"Telemetry"`
}

// Settings constrains configuration types accepted by Subscriber.
// Embed Config in a product configuration struct to satisfy Settings.
type Settings interface {
	base() Config
}

func (c Config) base() Config { return c }

// Validate checks that LogicalConsumer, Durable, and Generation are valid
// subscription names and, when present, validates Telemetry settings syntax
// without reading CA files from disk.
func (c Config) Validate() error {
	switch {
	case !inbox.ValidSubscriptionName(c.LogicalConsumer):
		return ErrConfig.Field("LogicalConsumer", configerr.Invalid)
	case !inbox.ValidSubscriptionName(c.Durable):
		return ErrConfig.Field("Durable", configerr.Invalid)
	case !inbox.ValidSubscriptionName(c.Generation):
		return ErrConfig.Field("Generation", configerr.Invalid)
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

// Subscriber describes a managed inbox subscriber executable.
type Subscriber[C Settings] struct {
	Owner       string
	ServiceName string
	// ConfigFile optionally sets the default YAML config path for [Subscriber.Main]
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	Stream     string
	Subject    string
	// CheckAccess verifies product-specific database privileges on startup and
	// readiness probes.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// Apply constructs the inbox.Handler after the worker PostgreSQL pool is
	// open, receiving the startup context, opened pool, validated configuration
	// C, and process resource scope for attaching owned dependencies.
	Apply func(ctx context.Context, pool *pgxpool.Pool, cfg C, life *proc.Scope) (inbox.Handler, error)
	// BeforeIntake optionally runs startup checks or hooks before message intake
	// begins.
	BeforeIntake worker.BeforeIntake
}

// Fixed adapts a prebuilt inbox.Handler for Subscriber.Apply.
func Fixed[C Settings](handler inbox.Handler) func(context.Context, *pgxpool.Pool, C, *proc.Scope) (inbox.Handler, error) {
	return func(context.Context, *pgxpool.Pool, C, *proc.Scope) (inbox.Handler, error) {
		return handler, nil
	}
}

// Main runs the subscriber process CLI using s.ConfigFile (overridable via -f;
// required when empty) and exits with the resulting process code.
func (s Subscriber[C]) Main() {
	s.command(s.ConfigFile).Main()
}

// Run validates s and cfg (including service.ValidateConfig and embedded Config
// checks), opens PostgreSQL, runs Apply with the opened pool and *proc.Scope,
// opens JetStream under the worker startup timeout, binds the durable pull
// consumer, publishes readiness once the pull iterator opens, and drains
// cleanly on context cancellation.
func (s Subscriber[C]) Run(ctx context.Context, cfg C) error {
	return s.command("").Run(ctx, cfg)
}

func (s Subscriber[C]) command(defaultConfig string) worker.Command[C] {
	return worker.Command[C]{
		Label:          worker.CommandLabel(s.ServiceName, "subscriber"),
		ConfigFile:     defaultConfig,
		StartupTimeout: worker.StartupTimeout,
		Validate:       s.validate,
		FailureReason:  s.failureReason,
		OnStop:         func() { slog.Info(s.logPrefix() + "_stopping") },
		OnDrained:      func(ctx context.Context) { slog.InfoContext(ctx, s.logPrefix()+"_drained") },
		RunValidated:   s.runValidated,
	}
}

func (s Subscriber[C]) runValidated(ctx context.Context, cfg C) error {
	base := cfg.base()
	if err := base.Validate(); err != nil {
		return worker.ConfigError(err)
	}
	opts := worker.Options{
		Owner:          s.Owner,
		ServiceName:    s.ServiceName,
		Postgres:       base.Postgres,
		Telemetry:      base.Telemetry,
		StartupTimeout: worker.StartupTimeout,
	}
	return worker.RunManaged(ctx, opts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
		return func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
			return s.assemble(startup, pool, cfg, base, life)
		}, nil
	})
}

func (s Subscriber[C]) assemble(startup context.Context, pool *pgxpool.Pool, cfg C, base Config, life *proc.Scope) (worker.Launch, error) {
	handler, err := s.Apply(startup, pool, cfg, life)
	if err != nil {
		return nil, err
	}
	if !handler.Valid() {
		return nil, configerr.ErrAssembly
	}
	if handler.Consumer() != base.LogicalConsumer {
		return nil, ErrConfig.Field("LogicalConsumer", configerr.Conflict)
	}
	session := boundSubscriber[C]{
		spec:    s,
		pool:    pool,
		cfg:     base,
		life:    life,
		handler: handler,
	}
	return func(runCtx context.Context, started func()) error {
		return session.serve(runCtx, startup, started)
	}, nil
}

type boundSubscriber[C Settings] struct {
	spec    Subscriber[C]
	pool    *pgxpool.Pool
	cfg     Config
	life    *proc.Scope
	handler inbox.Handler
}

func (b boundSubscriber[C]) serve(runCtx, startup context.Context, started func()) (runErr error) {
	subscriber, err := inbox.NewSubscriber(startup, b.pool)
	if err != nil {
		return err
	}
	if err := b.spec.CheckAccess(startup, b.pool); err != nil {
		if postgres.IsRequiredAccessFailure(err) {
			return ErrAccess
		}
		return err
	}
	client, err := jetstream.Open(startup, b.cfg.JetStream)
	if err != nil {
		return err
	}
	defer func() {
		if !errors.Is(runErr, worker.ErrDrainTimeout) {
			runErr = client.DrainAfterRun(runCtx, runErr)
		}
	}()
	consumer, err := client.Bind(startup, jetstream.ConsumerSpec{
		Stream:        b.spec.Stream,
		Durable:       b.cfg.Durable,
		Subject:       b.spec.Subject,
		HandlerBudget: inbox.HandlerBudget,
	})
	if err != nil {
		return err
	}
	signal := worker.NewReadiness(runCtx)
	defer func() {
		if drainErr := drainReadiness(signal); drainErr != nil {
			runErr = errors.Join(runErr, drainErr)
		}
	}()
	if b.spec.BeforeIntake != nil && startup.Err() == nil {
		if err := b.spec.BeforeIntake(startup, signal.Ready); err != nil {
			return err
		}
	}
	if err := startup.Err(); err != nil {
		return err
	}
	subscriber.OnIteratorOpen = func() (func(), error) {
		if err := startup.Err(); err != nil {
			return nil, err
		}
		if !client.Conn.IsConnected() {
			return nil, jetstream.ErrUnavailable
		}
		started()
		signal.Start(func(probe context.Context) bool {
			return b.ready(probe, client)
		})
		slog.InfoContext(runCtx, b.spec.logPrefix()+"_ready")
		return func() { signal.Close() }, nil
	}
	return subscriber.Run(runCtx, consumer, b.cfg.LogicalConsumer, b.cfg.Generation, b.handler)
}

func (b boundSubscriber[C]) ready(probe context.Context, client *jetstream.Client) bool {
	return client.Ready() &&
		inbox.CheckInboxAccess(probe, b.pool) == nil &&
		b.spec.CheckAccess(probe, b.pool) == nil &&
		b.life.CheckAccess(probe) == nil &&
		client.Ready()
}

func drainReadiness(signal *worker.Readiness) error {
	select {
	case <-signal.Close():
		return nil
	case <-time.After(readinessDrainTimeout):
		return worker.ErrDrainTimeout
	}
}

func (s Subscriber[C]) failureReason(err error) string {
	reasons := worker.StartupReasons{
		DrainTimeout: "subscriber_drain_timeout",
		AccessError:  ErrAccess,
		Fallback:     s.logPrefix() + "_failed",
		Domain: func(err error) (string, bool) {
			if cause, ok := jetstream.Reason(err); ok && cause != jetstream.ErrDrain.Error() {
				return cause, true
			}
			return "", false
		},
		Runtime: func(err error) (string, bool) {
			if cause, ok := jetstream.Reason(err); ok {
				return cause, true
			}
			switch {
			case errors.Is(err, inbox.ErrPull):
				return "inbox_pull_failed", true
			case errors.Is(err, inbox.ErrFetch):
				return "inbox_fetch_failed", true
			case errors.Is(err, inbox.ErrMetadataMismatch):
				return "inbox_metadata_mismatch", true
			default:
				return "", false
			}
		},
	}
	return reasons.Reason(err)
}

func (s Subscriber[C]) validate() error {
	if !worker.ValidIdentity(s.Owner, s.ServiceName) ||
		!inbox.ValidSubscriptionName(s.Stream) ||
		!inbox.ValidSubscriptionName(s.Subject) ||
		s.CheckAccess == nil || s.Apply == nil {
		return configerr.ErrAssembly
	}
	return nil
}

func (s Subscriber[C]) logPrefix() string {
	if !telemetry.ValidServiceName(s.ServiceName) {
		return "subscriber"
	}
	return strings.ReplaceAll(s.ServiceName, "-", "_")
}
