package jobs

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

type binding struct {
	queue   string
	decoder reflect.Type
	aliases []string
}

type WorkerValidator interface {
	ValidateWorker() error
}

type Registry struct {
	CheckAccess        func(context.Context) error
	Ready              func(context.Context) bool
	add                []func(*river.Workers) error
	periodic           []*river.PeriodicJob
	queues             map[string]river.QueueConfig
	kinds              map[string]binding
	checks             []func() error
	invalid            bool
	softStop           time.Duration
	totalDrain         time.Duration
	completedRetention time.Duration
}

func (r *Registry) EnableSchemaWideCompletedCleanup(retention time.Duration, approvedKinds ...string) {
	if r == nil {
		return
	}
	if retention <= 0 || r.completedRetention != 0 {
		r.invalid = true
		return
	}
	r.completedRetention = retention
	approved := slices.Sorted(slices.Values(approvedKinds))
	r.checks = append(r.checks, func() error {
		if !slices.Equal(approved, slices.Sorted(maps.Keys(r.kinds))) {
			return ErrRegistry
		}
		return nil
	})
}

func RegisterPeriodic[T river.JobArgs](r *Registry, queue string, every time.Duration) {
	if r == nil {
		return
	}
	var args T
	r.checks = append(r.checks, func() error {
		local, known := r.kinds[args.Kind()]
		if !known || queue == "" || every < time.Second || local.decoder != reflect.TypeFor[T]() {
			return ErrRegistry
		}
		_, polled := r.queues[queue]
		if local.queue == queue || (local.queue == "" && !polled) {
			return nil
		}
		return ErrRegistry
	})
	job := river.NewPeriodicJob(river.PeriodicInterval(every), func() (river.JobArgs, *river.InsertOpts) {
		return args, &river.InsertOpts{
			Queue: queue,
			UniqueOpts: river.UniqueOpts{ByState: []rivertype.JobState{
				rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning,
				rivertype.JobStateScheduled, rivertype.JobStateRetryable,
			}},
		}
	}, &river.PeriodicJobOpts{ID: args.Kind(), RunOnStart: true})
	r.periodic = append(r.periodic, job)
}

func NewRegistry() *Registry {
	return &Registry{queues: make(map[string]river.QueueConfig)}
}

func (r *Registry) SetStopBudget(softStop, totalDrain time.Duration) {
	if r == nil {
		return
	}
	r.softStop = softStop
	r.totalDrain = totalDrain
}

func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, w river.Worker[T]) {
	if r == nil {
		return
	}
	if r.queues == nil {
		r.queues = make(map[string]river.QueueConfig)
	}
	if old, ok := r.queues[queue]; ok && old.MaxWorkers != maxWorkers {
		r.invalid = true
		return
	}
	registerKind(r, queue, w)
	if isNilValue(w) {
		r.invalid = true
	} else if v, ok := w.(WorkerValidator); ok {
		r.checks = append(r.checks, v.ValidateWorker)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

func RegisterMaintenance[T river.JobArgs](r *Registry) {
	if r == nil {
		return
	}
	registerKind(r, "", river.WorkFunc(func(context.Context, *river.Job[T]) error {
		return ErrRegistry
	}))
}

func DeclareKind[T river.JobArgs](r *Registry, queue string) {
	if r == nil {
		return
	}
	var args T
	if queue == "" {
		r.invalid = true
		return
	}
	if local, known := r.kinds[args.Kind()]; known {
		if local.queue != queue || local.decoder != reflect.TypeFor[T]() || !slices.Equal(local.aliases, aliasesFor(args)) {
			r.invalid = true
		}
		return
	}
	registerKind(r, queue, river.WorkFunc(func(context.Context, *river.Job[T]) error { return ErrRegistry }))
	r.checks = append(r.checks, func() error {
		if _, polled := r.queues[queue]; polled {
			return ErrRegistry
		}
		return nil
	})
}

func aliasesFor(args river.JobArgs) []string {
	if aliases, ok := args.(river.JobArgsWithKindAliases); ok {
		return aliases.KindAliases()
	}
	return nil
}

func registerKind[T river.JobArgs](r *Registry, queue string, w river.Worker[T]) {
	var args T
	if r.kinds == nil {
		r.kinds = make(map[string]binding)
	}
	b := binding{queue: queue, decoder: reflect.TypeFor[T](), aliases: slices.Clone(aliasesFor(args))}
	r.kinds[args.Kind()] = b
	for _, alias := range b.aliases {
		r.kinds[alias] = b
	}
	if _, ok := any(args).(river.JobArgsWithHooks); ok {
		r.invalid = true
	}
	if _, ok := any(args).(river.JobArgsWithPlugins); ok {
		r.invalid = true
	}
	r.add = append(r.add, func(workers *river.Workers) error {
		return river.AddWorkerSafely(workers, w)
	})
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
