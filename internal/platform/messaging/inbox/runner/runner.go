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

const defaultStartupTimeout = worker.StartupTimeout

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
	// CheckAccess verifies product-specific database privileges on startup and readiness probes.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// Apply constructs the inbox.Handler after the worker PostgreSQL pool is
	// open, receiving the startup context, opened pool, validated configuration
	// C, and process resource scope for attaching owned dependencies.
	Apply func(ctx context.Context, pool *pgxpool.Pool, cfg C, life *proc.Scope) (inbox.Handler, error)
	// BeforeIntake optionally runs startup checks or hooks before message intake begins.
	BeforeIntake worker.BeforeIntake
}

// Fixed adapts a prebuilt inbox.Handler for Subscriber.Apply.
func Fixed[C Settings](handler inbox.Handler) func(context.Context, *pgxpool.Pool, C, *proc.Scope) (inbox.Handler, error) {
	return func(context.Context, *pgxpool.Pool, C, *proc.Scope) (inbox.Handler, error) { return handler, nil }
}

// Main runs the subscriber process CLI using s.ConfigFile (overridable via -f;
// required when empty) and exits with the resulting process code.
func (s Subscriber[C]) Main() {
	s.command(s.ConfigFile, defaultStartupTimeout).Main()
}

// Run validates s and cfg (including service.ValidateConfig and embedded Config
// checks), opens PostgreSQL, runs Apply with the opened pool and *proc.Scope,
// opens JetStream under the worker startup timeout, binds the durable pull
// consumer, publishes readiness once the pull iterator opens, and drains
// cleanly on context cancellation.
func (s Subscriber[C]) Run(ctx context.Context, cfg C) error {
	return s.run(ctx, cfg, defaultStartupTimeout)
}

func (s Subscriber[C]) run(ctx context.Context, cfg C, startupTimeout time.Duration) error {
	return s.command("", startupTimeout).Run(ctx, cfg)
}

func (s Subscriber[C]) command(defaultConfig string, startupTimeout time.Duration) worker.Command[C] {
	return worker.Command[C]{
		Label:          worker.CommandLabel(s.ServiceName, "subscriber"),
		ConfigFile:     defaultConfig,
		StartupTimeout: startupTimeout,
		Validate:       s.validate,
		FailureReason:  s.reason,
		OnStop:         func() { slog.Info(s.logPrefix() + "_stopping") },
		OnDrained:      func(ctx context.Context) { slog.InfoContext(ctx, s.logPrefix()+"_drained") },
		RunValidated: func(ctx context.Context, cfg C) error {
			return s.runValidated(ctx, cfg, startupTimeout)
		},
	}
}

func (s Subscriber[C]) runValidated(ctx context.Context, cfg C, startupTimeout time.Duration) error {
	if err := s.validate(); err != nil {
		return err
	}
	base := cfg.base()
	if err := base.Validate(); err != nil {
		return worker.ConfigError(err)
	}
	return worker.RunManaged(ctx, worker.Options{
		Owner:          s.Owner,
		ServiceName:    s.ServiceName,
		Postgres:       base.Postgres,
		Telemetry:      base.Telemetry,
		StartupTimeout: startupTimeout,
	}, func(context.Context, *proc.Scope) (worker.Assemble, error) {
		return func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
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
			return func(runCtx context.Context, started func()) error {
				return s.serve(runCtx, startup, pool, base, life, handler, started)
			}, nil
		}, nil
	})
}

func (s Subscriber[C]) serve(runCtx, startup context.Context, pool *pgxpool.Pool, cfg Config, life *proc.Scope, handler inbox.Handler, started func()) (runErr error) {
	subscriber, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		return err
	}
	if err := s.CheckAccess(startup, pool); err != nil {
		if postgres.IsRequiredAccessFailure(err) {
			return ErrAccess
		}
		return err
	}
	client, err := jetstream.Open(startup, cfg.JetStream)
	if err != nil {
		return err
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
		return err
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
			return client.Ready() && inbox.CheckInboxAccess(probe, pool) == nil &&
				s.CheckAccess(probe, pool) == nil &&
				life.CheckAccess(probe) == nil &&
				client.Ready()
		})
		slog.InfoContext(runCtx, s.logPrefix()+"_ready")
		return func() { signal.Close() }, nil
	}
	return subscriber.Run(runCtx, consumer, cfg.LogicalConsumer, cfg.Generation, handler)
}

func (s Subscriber[C]) reason(err error) string {
	return s.reasons().Reason(err)
}

func (s Subscriber[C]) reasons() worker.StartupReasons {
	return worker.StartupReasons{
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
}

func (s Subscriber[C]) validate() error {
	if !worker.ValidIdentity(s.Owner, s.ServiceName) ||
		s.Stream == "" || strings.TrimSpace(s.Stream) != s.Stream ||
		s.Subject == "" || strings.TrimSpace(s.Subject) != s.Subject ||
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
