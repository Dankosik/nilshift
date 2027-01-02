package worker

import (
	"context"
	"io"
	"time"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

// Command orchestrates CLI flag parsing, budgeted strict YAML config loading,
// upfront cancellation and config validation, redacted stderr failure
// reporting, and optional lifecycle stop/drain notifications for a managed
// worker executable.
type Command[C any] struct {
	// Label is the command prefix written to stderr by [ReportFailure].
	Label string
	// ConfigFile is the default YAML configuration path when -f is not passed.
	ConfigFile string
	// StartupTimeout bounds config loading and is recorded via
	// [WithStartupBudget]; defaults to [StartupTimeout] when zero and fails
	// with [configerr.ErrAssembly] when negative.
	StartupTimeout time.Duration
	// Validate checks static command wiring before checking ctx or loading
	// configuration.
	Validate func() error
	// FailureReason maps startup and shutdown errors to redacted stderr tokens;
	// defaults to zero-value [StartupReasons.Reason].
	FailureReason func(error) string
	// OnStop is optionally invoked via [context.AfterFunc] when ctx is
	// canceled during [Command.Execute]; Execute waits for OnStop to finish
	// before reporting failure or calling OnDrained.
	OnStop func()
	// OnDrained is optionally invoked after [Command.Execute] completes with a
	// nil error.
	OnDrained func(context.Context)
	// RunValidated executes the worker with a startup-budgeted context and
	// validated configuration C.
	RunValidated func(context.Context, C) error
}

// Main runs [Command.Execute] through [service.Main].
func (c Command[C]) Main() {
	service.Main(c.Execute)
}

// Execute runs [Command.Serve] with optional OnStop/OnDrained notifications,
// writing redacted failure diagnostics to stderr via [ReportFailure] on error.
func (c Command[C]) Execute(ctx context.Context, args []string, stderr io.Writer) int {
	var noticeDone chan struct{}
	var stopNotice func() bool
	if c.OnStop != nil {
		noticeDone = make(chan struct{})
		stopNotice = context.AfterFunc(ctx, func() {
			defer close(noticeDone)
			c.OnStop()
		})
	}
	err := c.Serve(ctx, args)
	if stopNotice != nil && (ctx.Err() != nil || !stopNotice()) {
		<-noticeDone
	}
	if err != nil {
		reason := c.FailureReason
		if reason == nil {
			reason = (StartupReasons{}).Reason
		}
		return ReportFailure(stderr, c.Label, err, reason)
	}
	if c.OnDrained != nil {
		c.OnDrained(ctx)
	}
	return 0
}

// Serve validates wiring, loads strict YAML configuration C within the shared
// startup budget, and invokes RunValidated.
func (c Command[C]) Serve(ctx context.Context, args []string) error {
	if err := c.check(); err != nil {
		return err
	}
	ctx = WithStartupBudget(ctx, c.StartupTimeout)
	startup, cancel := StartupContext(ctx)
	defer cancel()
	cfg, err := LoadConfig[C](startup, c.ConfigFile, args)
	if err != nil {
		return classifyStartupError(ctx, startup, err)
	}
	if err := startup.Err(); err != nil {
		return classifyStartupError(ctx, startup, err)
	}
	cancel()
	return c.RunValidated(ctx, cfg)
}

// Run validates wiring, checks ctx.Err(), validates cfg via
// [service.ValidateConfig] (wrapping errors with [ConfigError]), attaches the
// startup budget, and invokes RunValidated.
func (c Command[C]) Run(ctx context.Context, cfg C) error {
	if err := c.check(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = WithStartupBudget(ctx, c.StartupTimeout)
	if err := service.ValidateConfig(&cfg); err != nil {
		return ConfigError(err)
	}
	return c.RunValidated(ctx, cfg)
}

func (c Command[C]) check() error {
	if c.Validate != nil {
		if err := c.Validate(); err != nil {
			return err
		}
	}
	if c.StartupTimeout < 0 || c.RunValidated == nil {
		return configerr.ErrAssembly
	}
	return nil
}
