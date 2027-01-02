// Package jobs provides a fail-closed River worker registry, startup
// retained-kind and privilege verification, transactional local completion
// with uncertain-commit reconciliation, managed worker runners, and operator
// cleanup of completed jobs.
package jobs

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
)

const (
	defaultSoftStop  = time.Second
	minDrainHeadroom = 2 * time.Second
)

// RoutedArgs is implemented by River job argument types whose InsertOpts
// declare their target queue.
type RoutedArgs interface {
	river.JobArgs
	river.JobArgsWithInsertOpts
}

// WorkerValidator may be implemented by a [river.Worker] to validate its own
// invariants when [Registry] freezes into a River client.
type WorkerValidator interface {
	ValidateWorker() error
}

// Registry collects River workers, declared job kinds, periodic schedules,
// access checks, attempt guards, and drain budgets before freezing them into a
// River client during [Registry.Validate] or runner startup. Any invalid or
// conflicting registration records the first [ErrRegistry] failure and
// surfaces it when validated or started.
type Registry struct {
	// Connect runs during startup after privilege and retained-kind checks
	// succeed and before intake begins.
	Connect func(context.Context) error
	// Ready is evaluated alongside database access and River queue liveness on
	// readiness probes.
	Ready         func(context.Context) bool
	required      []func(context.Context) error
	periodic      []periodicJob
	queues        map[string]river.QueueConfig
	kinds         map[string]binding
	invalid       error
	guardAttempts bool
	budgetSet     bool
	drainReserve  time.Duration
	softStop      time.Duration
	totalDrain    time.Duration
}

// NewRegistry returns an empty [Registry].
func NewRegistry() *Registry {
	return &Registry{}
}

// Validate freezes and checks all workers, queues, periodic schedules, and
// stop budgets in r without opening a database connection.
func (r *Registry) Validate() error {
	_, err := r.newProcess(context.Background(), new(pgxpool.Pool))
	return err
}

// Register binds typed worker w to kind T on queue with concurrency
// maxWorkers. Every kind bound to a polled queue must have a local worker, all
// registrations on the same queue must specify identical maxWorkers, and job
// args implementing [river.JobArgsWithHooks] or [river.JobArgsWithPlugins] are
// rejected.
func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, w river.Worker[T]) {
	var bind func(*pgxpool.Pool) river.Worker[T]
	if !isNilValue(w) {
		bind = func(*pgxpool.Pool) river.Worker[T] { return w }
	}
	registerWorkerFactory(r, queue, maxWorkers, bind)
}

// RegisterWorker registers a typed River worker on the queue returned by
// T.InsertOpts().Queue with concurrency maxWorkers.
func RegisterWorker[T RoutedArgs](r *Registry, maxWorkers int, w river.Worker[T]) {
	var args T
	Register(r, args.InsertOpts().Queue, maxWorkers, w)
}

// DeclareKind registers kind T (and any kind aliases) on queue without polling
// queue locally. Use it for jobs owned by another worker process or retained
// historical kinds so startup binding verification accepts them; polling queue
// in the same registry without a local worker for T fails validation.
func DeclareKind[T river.JobArgs](r *Registry, queue string) {
	if r == nil {
		return
	}
	registerKind[T](r, queue, nil)
}

// Declare registers routed job kind T (and its aliases) on its queue without
// polling that queue locally so retained or remotely handled rows pass startup
// binding checks.
func Declare[T RoutedArgs](r *Registry) {
	var args T
	DeclareKind[T](r, args.InsertOpts().Queue)
}

// RegisterPeriodic schedules kind T on queue at interval every (minimum 1s,
// RunOnStart enabled, unique across non-terminal states). The kind, decoder
// type, and queue must match a registered or declared binding in r, and
// startup access checks will require [enqueue.InsertAccess].
func RegisterPeriodic[T river.JobArgs](r *Registry, queue string, every time.Duration) {
	if r == nil {
		return
	}
	var args T
	r.periodic = append(r.periodic, periodicJob{
		args:    args,
		decoder: reflect.TypeFor[T](),
		queue:   queue,
		every:   every,
	})
}

// Periodic declares routed job kind T on its queue and schedules it
// periodically every duration (at least 1s).
func Periodic[T RoutedArgs](r *Registry, every time.Duration) {
	var args T
	queue := args.InsertOpts().Queue
	DeclareKind[T](r, queue)
	RegisterPeriodic[T](r, queue, every)
}

// Require appends a required access check evaluated during startup and every
// readiness probe.
func (r *Registry) Require(check func(context.Context) error) {
	if r == nil {
		return
	}
	if check == nil {
		r.fail("missing_access_check")
		return
	}
	r.required = append(r.required, check)
}

// RequireAttemptGuard enables the attempt-fencing worker middleware and
// verifies at startup that the app.job_attempt_guard trigger is active on
// app.river_job so stale or rescued attempts cannot overwrite newer ones.
func (r *Registry) RequireAttemptGuard() {
	if r == nil {
		return
	}
	r.guardAttempts = true
}

// RequireDrainReserve raises the minimum window reserved between soft-stop and
// total drain (used, for example, by [Registry.RequireLocalCompletion] to
// reconcile uncertain commits during shutdown).
func (r *Registry) RequireDrainReserve(reserve time.Duration) {
	if r == nil {
		return
	}
	if reserve <= 0 {
		r.fail("invalid_drain_reserve")
		return
	}
	r.drainReserve = max(r.drainReserve, reserve)
}

// SetStopBudget sets explicit soft-stop and total-drain timeouts for River
// shutdown. Budgets must satisfy 0 < softStop < totalDrain and leave at least
// the required drain reserve; conflicting calls fail validation.
func (r *Registry) SetStopBudget(softStop, totalDrain time.Duration) {
	if r == nil {
		return
	}
	if r.budgetSet && (r.softStop != softStop || r.totalDrain != totalDrain) {
		r.fail("stop_budget_conflict")
		return
	}
	r.budgetSet = true
	r.softStop = softStop
	r.totalDrain = totalDrain
}

type registryError string

func (e registryError) Error() string { return ErrRegistry.Error() + " reason=" + string(e) }
func (registryError) Unwrap() error   { return ErrRegistry }

func (r *Registry) fail(reason string) {
	if r.invalid == nil {
		r.invalid = registryError(reason)
	}
}

type binding struct {
	queue   string
	decoder reflect.Type
	aliases []string
	local   bool
	add     func(*river.Workers, *pgxpool.Pool) error
}

type periodicJob struct {
	args    river.JobArgs
	decoder reflect.Type
	queue   string
	every   time.Duration
}

func (j periodicJob) insertParams() (river.JobArgs, *river.InsertOpts) {
	return j.args, &river.InsertOpts{
		Queue: j.queue,
		UniqueOpts: river.UniqueOpts{ByState: []rivertype.JobState{
			rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning,
			rivertype.JobStateScheduled, rivertype.JobStateRetryable,
		}},
	}
}

func (r *Registry) periodicJobs(ctx context.Context) ([]*river.PeriodicJob, error) {
	if len(r.periodic) == 0 {
		return nil, nil
	}
	validateInsert, err := newPeriodicValidator()
	if err != nil {
		return nil, err
	}
	scheduled := make([]*river.PeriodicJob, 0, len(r.periodic))
	for _, job := range r.periodic {
		kind := job.args.Kind()
		b, known := r.kinds[kind]
		if !known || b.queue != job.queue || b.decoder != job.decoder || job.every < time.Second {
			return nil, registryError("invalid_periodic_binding")
		}
		args, opts := job.insertParams()
		if err := validateInsert(ctx, args, opts); err != nil {
			return nil, err
		}
		scheduled = append(scheduled, river.NewPeriodicJob(
			river.PeriodicInterval(job.every),
			job.insertParams,
			&river.PeriodicJobOpts{ID: kind, RunOnStart: true},
		))
	}
	return scheduled, nil
}

func (r *Registry) stopBudget() (softStop, totalDrain time.Duration, err error) {
	softStop, totalDrain = r.softStop, r.totalDrain
	if softStop == 0 && totalDrain == 0 {
		softStop = defaultSoftStop
		if r.drainReserve > 0 {
			softStop += DefaultJobTimeout
		}
		totalDrain = softStop + max(minDrainHeadroom, r.drainReserve)
	}
	if softStop <= 0 || totalDrain <= softStop || totalDrain-softStop < r.drainReserve {
		return 0, 0, registryError("invalid_stop_budget")
	}
	return softStop, totalDrain, nil
}

func (r *Registry) workers(pool *pgxpool.Pool) (*river.Workers, error) {
	workers := river.NewWorkers()
	for _, kind := range slices.Sorted(maps.Keys(r.kinds)) {
		b := r.kinds[kind]
		if _, polled := r.queues[b.queue]; polled && !b.local {
			return nil, registryError("missing_queue_handler")
		}
		if err := b.add(workers, pool); err != nil {
			return nil, err
		}
	}
	return workers, nil
}

func registerWorkerFactory[T river.JobArgs](r *Registry, queue string, maxWorkers int, bind func(*pgxpool.Pool) river.Worker[T]) {
	if r == nil {
		return
	}
	if queue == "" {
		r.fail("missing_queue")
		return
	}
	if old, ok := r.queues[queue]; ok && old.MaxWorkers != maxWorkers {
		r.fail("queue_concurrency_conflict")
		return
	}
	if bind == nil {
		r.fail("missing_worker")
		return
	}
	if !registerKind(r, queue, bind) {
		return
	}
	if r.queues == nil {
		r.queues = make(map[string]river.QueueConfig)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

func registerKind[T river.JobArgs](r *Registry, queue string, bind func(*pgxpool.Pool) river.Worker[T]) bool {
	var args T
	local := bind != nil
	if queue == "" {
		r.fail("missing_queue")
		return false
	}
	if !enqueue.ValidQueue(queue) {
		r.fail("invalid_queue")
		return false
	}
	switch any(args).(type) {
	case river.JobArgsWithHooks, river.JobArgsWithPlugins:
		r.fail("unsupported_job_extension")
		return false
	}
	kind, decoder, aliases := args.Kind(), reflect.TypeFor[T](), aliasesFor(args)
	if old, ok := r.kinds[kind]; ok {
		if old.queue != queue || old.decoder != decoder || !slices.Equal(old.aliases, aliases) {
			r.fail("job_binding_conflict")
			return false
		}
		if !local {
			return true
		}
		if old.local {
			r.fail("duplicate_worker")
			return false
		}
	}
	if r.kinds == nil {
		r.kinds = make(map[string]binding)
	}
	if !local {
		bind = func(*pgxpool.Pool) river.Worker[T] {
			return river.WorkFunc(func(context.Context, *river.Job[T]) error { return ErrRegistry })
		}
	}
	r.kinds[kind] = binding{
		queue:   queue,
		decoder: decoder,
		aliases: slices.Clone(aliases),
		local:   local,
		add: func(workers *river.Workers, pool *pgxpool.Pool) error {
			w := bind(pool)
			if err := river.AddWorkerSafely(workers, w); err != nil {
				return registryError("invalid_worker_binding")
			}
			if v, ok := w.(WorkerValidator); ok && v.ValidateWorker() != nil {
				return registryError("invalid_worker")
			}
			return nil
		},
	}
	return true
}

func aliasesFor(args river.JobArgs) []string {
	if aliases, ok := args.(river.JobArgsWithKindAliases); ok {
		return aliases.KindAliases()
	}
	return nil
}

func isNilValue(val any) bool {
	if val == nil {
		return true
	}
	v := reflect.ValueOf(val)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
