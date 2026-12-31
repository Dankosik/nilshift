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

type binding struct {
	queue   string
	decoder reflect.Type
	aliases []string
	local   bool
	add     func(*river.Workers, *pgxpool.Pool) error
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
	queue := args.InsertOpts().Queue
	DeclareKind[T](r, queue)
	RegisterPeriodic[T](r, queue, every)
}

type registryError string

func (e registryError) Error() string { return ErrRegistry.Error() + " reason=" + string(e) }
func (registryError) Unwrap() error   { return ErrRegistry }

type WorkerValidator interface {
	ValidateWorker() error
}

type Registry struct {
	Connect       func(context.Context) error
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

func NewRegistry() *Registry {
	return &Registry{}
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

type periodicJob struct {
	args  river.JobArgs
	queue string
	every time.Duration
}

func RegisterPeriodic[T river.JobArgs](r *Registry, queue string, every time.Duration) {
	if r == nil {
		return
	}
	var args T
	r.periodic = append(r.periodic, periodicJob{args: args, queue: queue, every: every})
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
	jobs := make([]*river.PeriodicJob, 0, len(r.periodic))
	for _, job := range r.periodic {
		kind := job.args.Kind()
		b, known := r.kinds[kind]
		if !known || b.queue != job.queue || b.decoder != reflect.TypeOf(job.args) || job.every < time.Second {
			return nil, registryError("invalid_periodic_binding")
		}
		args, opts := job.insertParams()
		if err := validatePeriodicInsert(ctx, args, opts); err != nil {
			return nil, err
		}
		jobs = append(jobs, river.NewPeriodicJob(river.PeriodicInterval(job.every), job.insertParams,
			&river.PeriodicJobOpts{ID: kind, RunOnStart: true}))
	}
	return jobs, nil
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

func (r *Registry) stopBudget() (softStop, totalDrain time.Duration, err error) {
	softStop, totalDrain = r.softStop, r.totalDrain
	if softStop == 0 && totalDrain == 0 {
		softStop = time.Second
		if r.drainReserve > 0 {
			softStop += DefaultJobTimeout
		}
		totalDrain = softStop + max(2*time.Second, r.drainReserve)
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

func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, w river.Worker[T]) {
	var bind func(*pgxpool.Pool) river.Worker[T]
	if !isNilValue(w) {
		bind = func(*pgxpool.Pool) river.Worker[T] { return w }
	}
	registerWorkerFactory(r, queue, maxWorkers, bind)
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
	registerKind(r, queue, bind)
	if r.queues == nil {
		r.queues = make(map[string]river.QueueConfig)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

func DeclareKind[T river.JobArgs](r *Registry, queue string) {
	if r == nil {
		return
	}
	registerKind[T](r, queue, nil)
}

func aliasesFor(args river.JobArgs) []string {
	if aliases, ok := args.(river.JobArgsWithKindAliases); ok {
		return aliases.KindAliases()
	}
	return nil
}

func registerKind[T river.JobArgs](r *Registry, queue string, bind func(*pgxpool.Pool) river.Worker[T]) {
	var args T
	local := bind != nil
	if queue == "" {
		r.fail("missing_queue")
		return
	}
	if !enqueue.ValidQueue(queue) {
		r.fail("invalid_queue")
		return
	}
	switch any(args).(type) {
	case river.JobArgsWithHooks, river.JobArgsWithPlugins:
		r.fail("unsupported_job_extension")
		return
	}
	kind, decoder, aliases := args.Kind(), reflect.TypeFor[T](), aliasesFor(args)
	if old, ok := r.kinds[kind]; ok {
		if old.queue != queue || old.decoder != decoder || !slices.Equal(old.aliases, aliases) {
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
