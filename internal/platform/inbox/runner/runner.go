package runner

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

const defaultStartupTimeout = worker.StartupTimeout

var (
	ErrConfig = inbox.ErrConfig
	ErrAccess = inbox.ErrAccess

	errStartup = errors.New("subscriber_startup_failed")
)

type Config struct {
	Postgres        postgres.Config   `yaml:"Postgres"`
	JetStream       jetstream.Config  `yaml:"JetStream"`
	LogicalConsumer string            `yaml:"LogicalConsumer"`
	Durable         string            `yaml:"Durable"`
	Generation      string            `yaml:"Generation"`
	Telemetry       *telemetry.Config `yaml:"Telemetry"`
}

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

type Subscriber struct {
	Owner               string
	ServiceName         string
	Stream              string
	Subject             string
	CheckAccess         func(context.Context, *pgxpool.Pool) error
	Apply               func(logicalConsumer string) (inbox.Handler, error)
	BeforeIntake        worker.BeforeIntake
	buildOrderedHandler func() (inbox.Handler, error)
}

func (s Subscriber) Main(defaultConfig string) {
	service.Main(func(ctx context.Context, args []string, stderr io.Writer) int {
		noticeDone := make(chan struct{})
		stopNotice := context.AfterFunc(ctx, func() {
			defer close(noticeDone)
			slog.Info(s.stoppingEvent())
		})
		waitNotice := func() {
			if !stopNotice() {
				<-noticeDone
			}
		}
		defer waitNotice()
		return s.execute(ctx, execEnv{
			waitStopNotice: waitNotice,
			defaultConfig:  defaultConfig,
			args:           args,
			run:            s.Run,
			stderr:         stderr,
		})
	})
}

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
	var handler inbox.Handler
	var err error
	if s.buildOrderedHandler == nil {
		handler, err = s.Apply(cfg.LogicalConsumer)
		if err != nil {
			return err
		}
		if !handler.Valid() || handler.Ordered() {
			return configerr.ErrAssembly
		}
	}
	return worker.Run(ctx, worker.Options{
		Owner:          s.Owner,
		ServiceName:    s.ServiceName,
		Postgres:       cfg.Postgres,
		Telemetry:      cfg.Telemetry,
		StartupTimeout: startupTimeout,
	}, func(runCtx context.Context, pool *pgxpool.Pool) error {
		return s.serve(runCtx, pool, cfg, handler)
	})
}

func (s Subscriber) serve(runCtx context.Context, pool *pgxpool.Pool, cfg Config, handler inbox.Handler) (runErr error) {
	startup, cancel := worker.StartupContext(runCtx)
	defer cancel()
	subscriber, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	if err := s.CheckAccess(startup, pool); err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	if s.buildOrderedHandler != nil {
		handler, err = s.buildOrderedHandler()
		if err != nil {
			return classifyStartupError(runCtx, startup, err)
		}
		if err := handler.CheckOrderedAccess(startup, pool); err != nil {
			return classifyStartupError(runCtx, startup, err)
		}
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
		cancel()
		if !client.Conn.IsConnected() {
			return nil, jetstream.ErrUnavailable
		}
		signal.Start(func(probe context.Context) bool {
			return client.Conn.IsConnected() && inbox.CheckInboxAccess(probe, pool) == nil &&
				s.CheckAccess(probe, pool) == nil && (!handler.Ordered() || handler.CheckOrderedAccess(probe, pool) == nil) &&
				client.Conn.IsConnected()
		})
		slog.InfoContext(runCtx, s.readyEvent())
		return func() { signal.Close() }, nil
	}
	receive := func(ctx context.Context) error {
		return subscriber.Run(ctx, consumer, cfg.LogicalConsumer, cfg.Generation, handler)
	}
	if !handler.Ordered() {
		return receive(runCtx)
	}
	reconciler := inbox.Reconciler{Pool: pool, Handler: handler, LogicalConsumer: cfg.LogicalConsumer, Stream: s.Stream, Generation: cfg.Generation}
	return runOrdered(runCtx, reconciler, signal, receive)
}

func classifyStartupError(ctx, startup context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, jetstream.ErrConfig) ||
		errors.Is(err, jetstream.ErrConsumer) ||
		errors.Is(err, jetstream.ErrUnavailable) {
		return err
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errStartup
	}
	return err
}

func (s Subscriber) reason(err error) string {
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	switch {
	case errors.Is(err, ErrAccess):
		return ErrAccess.Error()
	case errors.Is(err, jetstream.ErrConsumer):
		return jetstream.ErrConsumer.Error()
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
	waitStopNotice func()
	defaultConfig  string
	args           []string
	run            func(context.Context, Config) error
	stderr         io.Writer
}

func (s Subscriber) fail(stderr io.Writer, err error) int {
	return worker.ReportFailure(stderr, worker.CommandLabel(s.ServiceName, "subscriber"), err, s.reason)
}

func (s Subscriber) execute(ctx context.Context, env execEnv) int {
	if err := s.validate(); err != nil {
		return s.fail(env.stderr, err)
	}
	cfg, err := worker.LoadConfig[Config](ctx, s.ServiceName, env.defaultConfig, env.args)
	if err != nil {
		return s.fail(env.stderr, err)
	}
	if err = ctx.Err(); err == nil {
		err = env.run(ctx, cfg)
	}
	if ctx.Err() != nil && env.waitStopNotice != nil {
		env.waitStopNotice()
	}
	if err != nil {
		return s.fail(env.stderr, err)
	}
	slog.InfoContext(ctx, s.drainedEvent())
	return 0
}

func (s Subscriber) validate() error {
	if !worker.ValidIdentity(s.Owner, s.ServiceName) ||
		s.Stream == "" || strings.TrimSpace(s.Stream) != s.Stream ||
		s.Subject == "" || strings.TrimSpace(s.Subject) != s.Subject ||
		s.CheckAccess == nil || (s.Apply == nil && s.buildOrderedHandler == nil) {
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

func (s Subscriber) readyEvent() string    { return s.logPrefix() + "_ready" }
func (s Subscriber) stoppingEvent() string { return s.logPrefix() + "_stopping" }
func (s Subscriber) drainedEvent() string  { return s.logPrefix() + "_drained" }
