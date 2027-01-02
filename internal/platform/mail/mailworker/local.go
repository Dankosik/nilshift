package mailworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

// LocalSource binds product database privilege checks, local transactional
// preparation, and an optional BeforeIntake hook to a mail worker.
type LocalSource struct {
	CheckAccess  func(context.Context, *pgxpool.Pool) error
	PrepareTx    func(context.Context, pgx.Tx, Delivery) (Prepared, error)
	BeforeIntake worker.BeforeIntake
}

// Valid reports whether CheckAccess and PrepareTx are both configured.
func (s LocalSource) Valid() bool {
	return s.CheckAccess != nil && s.PrepareTx != nil
}

// LocalWorker configures transport-specific settings and optional worker hooks
// for a local mail worker bound to a LocalSource.
type LocalWorker struct {
	Sender         Sender
	MaxWorkers     int
	SendTimeout    time.Duration
	MaxDeliveryAge time.Duration
	// PrepareTx optionally wraps or replaces LocalSource.PrepareTx inside the preparation transaction.
	PrepareTx    func(context.Context, pgx.Tx, Delivery) (Prepared, error)
	RecordSentTx func(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, receipt mail.Receipt) error
	// Register optionally adds extra River workers or access checks to the shared registry.
	Register func(*jobs.Registry, *pgxpool.Pool) error
}

// PrepareLocalRegistration validates source, calls open to construct the
// transport LocalWorker, and returns a jobs.Registration for the local mail
// worker.
func PrepareLocalRegistration(source LocalSource, open func() (LocalWorker, error)) (jobs.Registration, error) {
	if !source.Valid() || open == nil {
		return nil, jobs.ErrRegistry
	}
	spec, err := open()
	if err != nil {
		return nil, err
	}
	return source.Registration(spec)
}

// Registration validates s and spec and returns a jobs.Registration that wires
// the local transactional mail worker and any extra LocalWorker.Register hook
// into a jobs.Registry.
func (s LocalSource) Registration(spec LocalWorker) (jobs.Registration, error) {
	if !s.Valid() || isNilSender(spec.Sender) || spec.MaxDeliveryAge < 0 {
		return nil, jobs.ErrRegistry
	}
	if err := ValidateTimeouts(0, spec.SendTimeout); err != nil {
		return nil, err
	}
	count, err := ResolveWorkerCount(spec.MaxWorkers)
	if err != nil {
		return nil, err
	}
	prepareTx := s.PrepareTx
	if spec.PrepareTx != nil {
		prepareTx = spec.PrepareTx
	}
	return func(r *jobs.Registry, pool *pgxpool.Pool) error {
		w := &Worker{
			Pool:           pool,
			Sender:         spec.Sender,
			Source:         TxSource(prepareTx),
			RecordSentTx:   spec.RecordSentTx,
			SendTimeout:    spec.SendTimeout,
			MaxDeliveryAge: spec.MaxDeliveryAge,
		}
		if err := w.Register(r, count, s.CheckAccess); err != nil {
			return err
		}
		if spec.Register != nil {
			return spec.Register(r, pool)
		}
		return nil
	}, nil
}

// PrepareLocalAssemble validates source and ctx, builds the jobs.Registration
// via prepare, and returns its jobs.Assemble adapter.
func PrepareLocalAssemble(ctx context.Context, source LocalSource, prepare func() (jobs.Registration, error)) (jobs.Assemble, error) {
	if !source.Valid() || prepare == nil {
		return nil, jobs.ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	register, err := prepare()
	if err != nil {
		return nil, err
	}
	if register == nil {
		return nil, jobs.ErrRegistry
	}
	return register.Assemble, nil
}

// LocalCommand builds a managed jobs.Command for a local mail worker. It leaves
// Prepare nil when source is invalid or prepare is nil so startup fails fast
// with jobs.ErrRegistry before configuration loading.
func LocalCommand[C jobs.Settings](owner, configFile string, source LocalSource, prepare func(C, *proc.Scope) (jobs.Registration, error)) jobs.Command[C] {
	cmd := jobs.Command[C]{
		Owner:        owner,
		ConfigFile:   configFile,
		BeforeIntake: source.BeforeIntake,
	}
	if source.Valid() && prepare != nil {
		cmd.Prepare = func(ctx context.Context, cfg C, life *proc.Scope) (jobs.Assemble, error) {
			return PrepareLocalAssemble(ctx, source, func() (jobs.Registration, error) {
				return prepare(cfg, life)
			})
		}
	}
	return cmd
}

// RunLocalWithConfig validates source and runs a local mail worker directly
// against pool using prepare to open transport resources owned by the runner's
// proc.Scope.
func RunLocalWithConfig(ctx context.Context, pool *pgxpool.Pool, source LocalSource, prepare func(*proc.Scope) (jobs.Registration, error)) error {
	if !source.Valid() || prepare == nil {
		return jobs.ErrRegistry
	}
	runner := jobs.Runner{BeforeIntake: source.BeforeIntake}
	return runner.RunWithPool(ctx, pool, jobs.Prepared(func(startup context.Context, life *proc.Scope) (jobs.Assemble, error) {
		return PrepareLocalAssemble(startup, source, func() (jobs.Registration, error) {
			return prepare(life)
		})
	}))
}

// RunLocal validates source and spec and runs a local mail worker directly
// against pool with a caller-supplied Sender.
func RunLocal(ctx context.Context, pool *pgxpool.Pool, source LocalSource, spec LocalWorker) error {
	register, err := source.Registration(spec)
	if err != nil {
		return err
	}
	runner := jobs.Runner{BeforeIntake: source.BeforeIntake}
	return runner.RunWithPool(ctx, pool, register.Assemble)
}
