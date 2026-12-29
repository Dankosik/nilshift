package jobs

import (
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
)

type binding struct {
	queue   string
	decoder reflect.Type
	aliases []string
	local   bool
	add     func(*river.Workers) error
}

type RoutedArgs interface {
	river.JobArgs
	river.JobArgsWithInsertOpts
}

func RegisterWorker[T RoutedArgs](r *Registry, maxWorkers int, w river.Worker[T]) {
	var args T
	Register(r, args.InsertOpts().Queue, maxWorkers, w)
}

func Declare[T RoutedArgs](r *Registry) {
	var args T
	DeclareKind[T](r, args.InsertOpts().Queue)
}

func Periodic[T RoutedArgs](r *Registry, every time.Duration) {
	var args T
	Declare[T](r)
	RegisterPeriodic[T](r, args.InsertOpts().Queue, every)
}

type registryError string

func (e registryError) Error() string { return ErrRegistry.Error() + " reason=" + string(e) }
func (registryError) Unwrap() error   { return ErrRegistry }

type WorkerValidator interface {
	ValidateWorker() error
}

type Registry struct {
	Connect       func(context.Context) error
	required      []func(context.Context) error
	Ready         func(context.Context) bool
	periodic      []*river.PeriodicJob
	queues        map[string]river.QueueConfig
	kinds         map[string]binding
	checks        []func(context.Context) error
	invalid       error
	guardAttempts bool
	budgetSet     bool
	drainReserve  time.Duration
	softStop      time.Duration
	totalDrain    time.Duration
}

func (r *Registry) fail(reason string) {
	if r.invalid == nil {
		r.invalid = registryError(reason)
	}
}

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

func RegisterPeriodic[T river.JobArgs](r *Registry, queue string, every time.Duration) {
	if r == nil {
		return
	}
	var args T
	construct := func() (river.JobArgs, *river.InsertOpts) {
		return args, &river.InsertOpts{
			Queue: queue,
			UniqueOpts: river.UniqueOpts{ByState: []rivertype.JobState{
				rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning,
				rivertype.JobStateScheduled, rivertype.JobStateRetryable,
			}},
		}
	}
	r.checks = append(r.checks, func(ctx context.Context) error {
		local, known := r.kinds[args.Kind()]
		if !known || !enqueue.ValidQueue(queue) || every < time.Second || local.decoder != reflect.TypeFor[T]() || local.queue != queue {
			return registryError("invalid_periodic_binding")
		}
		jobArgs, opts := construct()
		return validatePeriodicInsert(ctx, jobArgs, opts)
	})
	job := river.NewPeriodicJob(river.PeriodicInterval(every), construct, &river.PeriodicJobOpts{ID: args.Kind(), RunOnStart: true})
	r.periodic = append(r.periodic, job)
}

func NewRegistry() *Registry {
	return &Registry{queues: make(map[string]river.QueueConfig)}
}

func (r *Registry) RequireAttemptGuard() {
	r.guardAttempts = true
}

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

func (r *Registry) stopBudget() (softStop, totalDrain time.Duration) {
	if r.softStop != 0 || r.totalDrain != 0 {
		return r.softStop, r.totalDrain
	}
	if r.drainReserve > 0 {
		return DefaultJobTimeout + softStopTimeout, DefaultJobTimeout + drainTimeout
	}
	return softStopTimeout, drainTimeout
}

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

func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, w river.Worker[T]) {
	if r == nil {
		return
	}
	if queue == "" {
		r.fail("missing_queue")
		return
	}
	if r.queues == nil {
		r.queues = make(map[string]river.QueueConfig)
	}
	if old, ok := r.queues[queue]; ok && old.MaxWorkers != maxWorkers {
		r.fail("queue_concurrency_conflict")
		return
	}
	if isNilValue(w) {
		r.fail("missing_worker")
		return
	}
	registerKind(r, queue, w, true)
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

func DeclareKind[T river.JobArgs](r *Registry, queue string) {
	if r == nil {
		return
	}
	registerKind(r, queue, river.WorkFunc(func(context.Context, *river.Job[T]) error { return ErrRegistry }), false)
}

func aliasesFor(args river.JobArgs) []string {
	if aliases, ok := args.(river.JobArgsWithKindAliases); ok {
		return aliases.KindAliases()
	}
	return nil
}

func registerKind[T river.JobArgs](r *Registry, queue string, w river.Worker[T], local bool) {
	var args T
	if queue == "" {
		r.fail("missing_queue")
		return
	}
	switch any(args).(type) {
	case river.JobArgsWithHooks, river.JobArgsWithPlugins:
		r.fail("unsupported_job_extension")
		return
	}
	if r.kinds == nil {
		r.kinds = make(map[string]binding)
	}
	if old, ok := r.kinds[args.Kind()]; ok {
		if old.queue != queue || old.decoder != reflect.TypeFor[T]() || !slices.Equal(old.aliases, aliasesFor(args)) {
			r.fail("job_binding_conflict")
			return
		}
		if !local {
			return
		}
		if old.local {
			r.fail("duplicate_worker")
			return
		}
	}
	r.kinds[args.Kind()] = binding{
		queue: queue, decoder: reflect.TypeFor[T](), aliases: slices.Clone(aliasesFor(args)), local: local,
		add: func(workers *river.Workers) error {
			if err := river.AddWorkerSafely(workers, w); err != nil {
				return registryError("invalid_worker_binding")
			}
			if v, ok := w.(WorkerValidator); ok && v.ValidateWorker() != nil {
				return registryError("invalid_worker")
			}
			return nil
		},
	}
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
