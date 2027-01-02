package service

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

// Main installs the default redacted correlation slog.Logger on os.Stdout,
// subscribes a context to os.Interrupt and syscall.SIGTERM, calls exec with
// command-line arguments and os.Stderr, and exits with code when non-zero.
func Main(exec func(context.Context, []string, io.Writer) int) {
	slog.SetDefault(correlation.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := exec(ctx, args, os.Stderr)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

// RunConfigured runs a configured executable through Main: it loads YAML config
// C via LoadConfig (using defaultFile unless overridden by -f), invokes run,
// and on error writes "<name> <failure(err)>" to stderr and exits with code 1.
// A nil failure defaults to LocalStartupReason; a nil run fails with
// configerr.ErrAssembly.
func RunConfigured[C any](name, defaultFile string, run func(context.Context, C) error, failure func(error) string) {
	Main(func(ctx context.Context, args []string, stderr io.Writer) int {
		return runConfigured(ctx, name, defaultFile, args, stderr, run, failure)
	})
}

func runConfigured[C any](ctx context.Context, name, defaultFile string, args []string, stderr io.Writer, run func(context.Context, C) error, failure func(error) string) int {
	if failure == nil {
		failure = LocalStartupReason
	}
	var err error
	if run == nil {
		err = configerr.ErrAssembly
	} else {
		var cfg C
		if cfg, err = LoadConfig[C](ctx, defaultFile, args); err == nil {
			err = run(ctx, cfg)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, name, failure(err))
		return 1
	}
	return 0
}

// LoadConfig parses at most one -f <path> flag from args (rejecting positional
// arguments, duplicate -f flags, or blank paths) and loads struct C via Load.
// It returns configerr.ErrAssembly if ctx is nil and fails promptly with
// ctx.Err() if ctx is canceled before or during loading.
func LoadConfig[C any](ctx context.Context, defaultFile string, args []string) (C, error) {
	var zero C
	if ctx == nil {
		return zero, configerr.ErrAssembly
	}
	path, err := parseConfigFlag(defaultFile, args)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	cfg, err := Load[C](path)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return cfg, nil
}

func parseConfigFlag(defaultFile string, args []string) (string, error) {
	flags := flag.NewFlagSet("", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultFile
	var count int
	flags.Func("f", "configuration file", func(value string) error {
		count++
		file = value
		return nil
	})
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return "", errConfigInput.WithReason("invalid_flags")
	}
	if count > 1 {
		return "", errConfigInput.Field("-f", configerr.Conflict)
	}
	if strings.TrimSpace(file) == "" {
		return "", errConfigInput.Field("-f", configerr.Required)
	}
	return file, nil
}

// StartupFailureCause maps configuration, assembly, listener, and trust startup
// failures to a stable redacted diagnostic token. Context cancellation and
// deadlines are excluded so callers can layer higher-precedence errors ahead
// of [StartupContextCause].
func StartupFailureCause(err error) (string, bool) {
	if reason, ok := configerr.Diagnostic(err); ok {
		return reason, true
	}
	for _, cause := range []error{ErrListen, ErrTrust} {
		if errors.Is(err, cause) {
			return cause.Error(), true
		}
	}
	return "", false
}

// StartupContextCause maps context.Canceled and context.DeadlineExceeded to
// "startup_canceled" and "startup_timeout".
func StartupContextCause(err error) (string, bool) {
	if errors.Is(err, context.Canceled) {
		return "startup_canceled", true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "startup_timeout", true
	}
	return "", false
}

// StartupCause maps common service startup errors via [StartupFailureCause]
// followed by [StartupContextCause].
func StartupCause(err error) (string, bool) {
	if reason, ok := StartupFailureCause(err); ok {
		return reason, true
	}
	return StartupContextCause(err)
}

// LocalStartupReason maps local service startup errors via [StartupCause],
// falling back to "startup or shutdown failed" for unrecognized errors.
func LocalStartupReason(err error) string {
	if reason, ok := StartupCause(err); ok {
		return reason
	}
	return "startup or shutdown failed"
}
