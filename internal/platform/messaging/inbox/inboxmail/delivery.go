// Package inboxmail connects a deduplicating inbox consumer to transactional
// mail delivery enqueuing and duplicate/redrive verification.
package inboxmail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	errNoRunnableJob = errors.New("pending mail without runnable job")
	// ErrTerminalJob indicates a pending mail_deliveries row only has terminal River jobs and requires intervention.
	ErrTerminalJob = fmt.Errorf("terminal job: %w", errNoRunnableJob)
)

// Delivery wraps a verified inbox.Handler that enqueues transactional mail
// deliveries and verifies matching delivery/job state on duplicates and redrive.
type Delivery struct {
	handler inbox.Handler
	decode  func(event.Message) (event.Identity, mailenqueue.Spec, error)
}

// New constructs a verified mail-enqueuing Delivery for consumer that decodes
// events with decode, builds a mailenqueue.Spec with spec, and tolerates
// duplicate delivery keys only when the existing row matches and has a runnable
// or completed job.
func New[T any](consumer string, decode func(event.Message) (event.Identity, T, error), spec func(T) mailenqueue.Spec) (Delivery, error) {
	if !inbox.ValidSubscriptionName(consumer) || decode == nil || spec == nil {
		return Delivery{}, configerr.ErrAssembly
	}
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return Delivery{}, err
	}
	intent := func(msg event.Message) (event.Identity, mailenqueue.Spec, error) {
		id, fact, err := decode(msg)
		if err != nil {
			return event.Identity{}, mailenqueue.Spec{}, err
		}
		return id, spec(fact), nil
	}
	record := func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, want mailenqueue.Spec) error {
		err := mailenqueue.RecordTx(ctx, tx, inserter, want)
		if errors.Is(err, mailenqueue.ErrNotCreated) {
			return checkDuplicate(ctx, tx, d, id, want)
		}
		return err
	}
	verify := func(ctx context.Context, tx pgx.Tx, want mailenqueue.Spec) (bool, error) {
		return recordedDelivery(verifyDeliveryJob(ctx, tx, want))
	}
	return Delivery{
		handler: inbox.HandleVerified(consumer, intent, record, verify),
		decode:  intent,
	}, nil
}

// Handler returns the underlying verified inbox.Handler.
func (d Delivery) Handler() inbox.Handler {
	return d.handler
}

func checkDuplicate(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, want mailenqueue.Spec) error {
	err := verifyDeliveryJob(ctx, tx, want)
	if errors.Is(err, pgx.ErrNoRows) {
		return inbox.ErrConflict
	}
	if err != nil && !errors.Is(err, errNoRunnableJob) {
		return err
	}
	slog.InfoContext(ctx, "mail_delivery_duplicate",
		slog.String("event_id", id.ID),
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence))
	return err
}

// CheckAccess verifies River insert privileges and app.mail_deliveries
// insert/select privileges required by Delivery.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, "SELECT "+enqueue.InsertAccess+" AND "+mailenqueue.DeliveryAccess+`
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'SELECT'))
			FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id','template_name','template_version','status']) AS col)`)
}

// Subscriber returns a runner.Subscriber wired with CheckAccess and the
// Delivery handler constructed by open.
func Subscriber(owner, service, stream, subject string, open func() (Delivery, error)) runner.Subscriber[runner.Config] {
	return runner.Subscriber[runner.Config]{
		Owner: owner, ServiceName: service, Stream: stream, Subject: subject,
		CheckAccess: CheckAccess,
		Apply: func(context.Context, *pgxpool.Pool, runner.Config, *proc.Scope) (inbox.Handler, error) {
			if open == nil {
				return inbox.Handler{}, configerr.ErrAssembly
			}
			d, err := open()
			return d.Handler(), err
		},
	}
}

// Match reports whether msg has a matching app.inbox receipt and an accounted
// app.mail_deliveries row inside tx. It returns inbox.ErrConflict on mismatched
// specs and wraps inbox.ErrUncertain when a pending row lacks a runnable job.
func (d Delivery) Match(ctx context.Context, tx pgx.Tx, msg inbox.Delivery) (bool, error) {
	if d.decode == nil || tx == nil || msg.LogicalConsumer != d.handler.Consumer() {
		return false, configerr.ErrAssembly
	}
	envelope, err := event.Parse(msg.Message)
	if err != nil {
		return false, err
	}
	id, spec, err := d.decode(msg.Message)
	if err != nil {
		return false, err
	}
	if id != envelope {
		return false, inbox.ErrConflict
	}
	found, err := msg.Match(ctx, tx, id)
	if err != nil {
		return false, err
	}
	deliveryErr := verifyDeliveryJob(ctx, tx, spec)
	if !found && errors.Is(deliveryErr, pgx.ErrNoRows) {
		return false, nil
	}
	if !found && (deliveryErr == nil || errors.Is(deliveryErr, errNoRunnableJob)) {
		found, err = msg.Match(ctx, tx, id)
		if err != nil || !found {
			return false, err
		}
	}
	return recordedDelivery(deliveryErr)
}

func recordedDelivery(err error) (bool, error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return false, inbox.ErrConflict
	case errors.Is(err, errNoRunnableJob):
		return false, errors.Join(inbox.ErrUncertain, err)
	default:
		return err == nil, err
	}
}

func verifyDeliveryJob(ctx context.Context, tx pgx.Tx, spec mailenqueue.Spec) error {
	const query = `SELECT
		d.source_kind=@source_kind AND d.source_id::text=@source_id
			AND d.template_name=@template_name AND d.template_version=@template_version,
		d.status <> 'pending' OR (
			SELECT CASE
				WHEN bool_or(j.state IN (` + enqueue.RunnableStatesSQL + `)) THEN true
				WHEN bool_and(j.state IN (` + enqueue.TerminalStatesSQL + `)) THEN false
			END
			FROM app.river_job j
			WHERE j.kind=@kind AND j.queue=@queue AND j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		)
		FROM app.mail_deliveries d
		WHERE d.delivery_key=@delivery_key`
	args := pgx.StrictNamedArgs{
		"delivery_key":     spec.DeliveryKey,
		"source_kind":      spec.SourceKind,
		"source_id":        spec.SourceID,
		"template_name":    spec.Template.Name,
		"template_version": spec.Template.Version,
		"kind":             mailenqueue.Kind,
		"queue":            mailenqueue.Queue,
	}
	var same bool
	var accounted *bool
	err := tx.QueryRow(ctx, query, args).Scan(&same, &accounted)
	switch {
	case err != nil:
		return err
	case !same:
		return inbox.ErrConflict
	case accounted == nil:
		return errNoRunnableJob
	case !*accounted:
		return ErrTerminalJob
	default:
		return nil
	}
}
