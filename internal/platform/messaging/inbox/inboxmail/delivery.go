// Package inboxmail connects a deduplicating inbox consumer to transactional
// mail delivery enqueuing and duplicate/redrive verification.
package inboxmail

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"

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

const (
	accessCheckSQL = "SELECT " + enqueue.InsertAccess + " AND " + mailenqueue.DeliveryAccess + `
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'SELECT'))
			FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id','template_name','template_version','status']) AS col)`

	inspectDeliveryJobSQL = `SELECT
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
)

var (
	// ErrTerminalJob indicates a pending mail_deliveries row only has terminal
	// River jobs and requires intervention.
	ErrTerminalJob   = errors.New("terminal job: pending mail without runnable job")
	errNoRunnableJob = errors.New("pending mail without runnable job")
)

type deliveryState uint8

const (
	deliveryAbsent deliveryState = iota
	deliveryConflict
	deliveryAccounted
	deliveryNoRunnableJob
	deliveryTerminalJob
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
		state, err := inspectDeliveryJob(ctx, tx, want)
		if err != nil {
			return false, err
		}
		return deliveryStateOutcome(state)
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

// CheckAccess verifies River insert privileges and app.mail_deliveries
// insert/select privileges required by Delivery.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, accessCheckSQL)
}

// Subscriber returns a runner.Subscriber wired with CheckAccess and the
// Delivery handler constructed by open.
func Subscriber(owner, service, stream, subject string, open func() (Delivery, error)) runner.Subscriber[runner.Config] {
	return runner.Subscriber[runner.Config]{
		Owner:       owner,
		ServiceName: service,
		Stream:      stream,
		Subject:     subject,
		CheckAccess: CheckAccess,
		Apply: func(context.Context, *pgxpool.Pool, runner.Config, *proc.Scope) (inbox.Handler, error) {
			if open == nil {
				return inbox.Handler{}, configerr.ErrAssembly
			}
			d, err := open()
			if err != nil {
				return inbox.Handler{}, err
			}
			return d.Handler(), nil
		},
	}
}

// Match reports whether msg has a matching app.inbox receipt and an accounted
// app.mail_deliveries row inside tx. It returns inbox.ErrConflict on mismatched
// specs and wraps inbox.ErrUncertain when a pending row lacks a runnable job.
func (d Delivery) Match(ctx context.Context, tx pgx.Tx, msg inbox.Delivery) (bool, error) {
	if d.decode == nil || isNilTx(tx) || msg.LogicalConsumer != d.handler.Consumer() {
		return false, configerr.ErrAssembly
	}
	id, spec, err := d.decodeChecked(msg.Message)
	if err != nil {
		return false, err
	}
	hasReceipt, err := msg.Match(ctx, tx, id)
	if err != nil {
		return false, err
	}
	state, err := inspectDeliveryJob(ctx, tx, spec)
	if err != nil {
		return false, err
	}
	if !hasReceipt {
		switch state {
		case deliveryAbsent:
			return false, nil
		case deliveryConflict:
			return false, inbox.ErrConflict
		case deliveryAccounted, deliveryNoRunnableJob, deliveryTerminalJob:
			hasReceipt, err = msg.Match(ctx, tx, id)
			if err != nil || !hasReceipt {
				return false, err
			}
		}
	}
	return deliveryStateOutcome(state)
}

func (d Delivery) decodeChecked(msg event.Message) (event.Identity, mailenqueue.Spec, error) {
	envelope, err := event.Parse(msg)
	if err != nil {
		return event.Identity{}, mailenqueue.Spec{}, err
	}
	isolated := event.Message{Subject: msg.Subject, Data: bytes.Clone(msg.Data)}
	id, spec, err := d.decode(isolated)
	if err != nil {
		return event.Identity{}, mailenqueue.Spec{}, err
	}
	if id != envelope {
		return event.Identity{}, mailenqueue.Spec{}, inbox.ErrConflict
	}
	return id, spec, nil
}

func checkDuplicate(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, want mailenqueue.Spec) error {
	state, err := inspectDeliveryJob(ctx, tx, want)
	if err != nil {
		return err
	}
	switch state {
	case deliveryAbsent, deliveryConflict:
		return inbox.ErrConflict
	case deliveryAccounted:
		logDuplicateDelivery(ctx, d, id)
		return nil
	case deliveryNoRunnableJob:
		logDuplicateDelivery(ctx, d, id)
		return errNoRunnableJob
	case deliveryTerminalJob:
		logDuplicateDelivery(ctx, d, id)
		return ErrTerminalJob
	}
	return inbox.ErrConflict
}

func deliveryStateOutcome(state deliveryState) (bool, error) {
	switch state {
	case deliveryAccounted:
		return true, nil
	case deliveryAbsent, deliveryConflict:
		return false, inbox.ErrConflict
	case deliveryNoRunnableJob:
		return false, errors.Join(inbox.ErrUncertain, errNoRunnableJob)
	case deliveryTerminalJob:
		return false, errors.Join(inbox.ErrUncertain, ErrTerminalJob)
	}
	return false, inbox.ErrConflict
}

func inspectDeliveryJob(ctx context.Context, tx pgx.Tx, spec mailenqueue.Spec) (deliveryState, error) {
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
	err := tx.QueryRow(ctx, inspectDeliveryJobSQL, args).Scan(&same, &accounted)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return deliveryAbsent, nil
	case err != nil:
		return deliveryAbsent, err
	case !same:
		return deliveryConflict, nil
	case accounted == nil:
		return deliveryNoRunnableJob, nil
	case !*accounted:
		return deliveryTerminalJob, nil
	default:
		return deliveryAccounted, nil
	}
}

func logDuplicateDelivery(ctx context.Context, d inbox.Delivery, id event.Identity) {
	slog.InfoContext(ctx, "mail_delivery_duplicate",
		slog.String("event_id", id.ID),
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence),
	)
}

func isNilTx(tx pgx.Tx) bool {
	if tx == nil {
		return true
	}
	rv := reflect.ValueOf(tx)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
