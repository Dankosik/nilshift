package inboxmail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/service/configerr"
)

var ErrTerminalJob = fmt.Errorf("pending mail with terminal job: %w", inbox.ErrUncertain)

type Delivery struct {
	handler inbox.Handler
	decode  func(event.Message) (event.Identity, mailenqueue.Spec, error)
}

func New[T any](decode func(event.Message) (event.Identity, T, error), spec func(T) mailenqueue.Spec) (Delivery, error) {
	if decode == nil || spec == nil {
		return Delivery{}, configerr.ErrAssembly
	}
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return Delivery{}, err
	}
	handler := inbox.Handle(decode, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact T) error {
		want := spec(fact)
		created, err := mailenqueue.RecordTx(ctx, tx, inserter, want)
		if err != nil || created {
			return err
		}
		if err := checkDuplicateDelivery(ctx, tx, want); err != nil {
			return err
		}
		slog.InfoContext(ctx, "mail_delivery_duplicate",
			slog.String("event_id", id.ID),
			slog.String("logical_consumer", d.LogicalConsumer),
			slog.String("stream", d.Stream),
			slog.String("stream_generation", d.Generation),
			slog.Uint64("sequence", d.Sequence))
		return nil
	})
	return Delivery{
		handler: handler,
		decode: func(msg event.Message) (event.Identity, mailenqueue.Spec, error) {
			id, fact, err := decode(msg)
			if err != nil {
				return event.Identity{}, mailenqueue.Spec{}, err
			}
			return id, spec(fact), nil
		},
	}, nil
}

func (d Delivery) Handler() inbox.Handler {
	return d.handler
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, "SELECT "+mailenqueue.AccessSQL+`
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'SELECT'))
			FROM unnest(ARRAY['delivery_key','source_kind','source_id','template_name','template_version']) AS col)`)
}

func Subscriber(owner, service, stream, subject string, open func() (Delivery, error)) runner.Subscriber {
	return runner.Subscriber{
		Owner: owner, ServiceName: service, Stream: stream, Subject: subject,
		CheckAccess: CheckAccess,
		Apply: func(string) (inbox.Handler, error) {
			if open == nil {
				return inbox.Handler{}, configerr.ErrAssembly
			}
			d, err := open()
			return d.Handler(), err
		},
	}
}

func (d Delivery) Match(ctx context.Context, tx pgx.Tx, msg inbox.Delivery) (bool, error) {
	if d.decode == nil || tx == nil {
		return false, configerr.ErrAssembly
	}
	id, spec, err := d.decode(msg.Message)
	if err != nil {
		return false, err
	}
	found, err := msg.Match(ctx, tx, id)
	if err != nil {
		return false, err
	}
	err = verifyDeliveryJob(ctx, tx, spec)
	if errors.Is(err, pgx.ErrNoRows) {
		if found {
			return false, inbox.ErrConflict
		}
		return false, nil
	}
	if err != nil && !errors.Is(err, inbox.ErrUncertain) {
		return false, err
	}
	if !found {
		matched, matchErr := msg.Match(ctx, tx, id)
		if matchErr != nil || !matched {
			return false, matchErr
		}
	}
	return err == nil, err
}

func (d Delivery) Redrive(ctx context.Context, pool *pgxpool.Pool, quarantineID uuid.UUID) error {
	return inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.RedriveVerifiedTx(ctx, tx, quarantineID, d.handler, func(ctx context.Context, tx pgx.Tx, msg inbox.Delivery, id event.Identity) error {
			got, spec, err := d.decode(msg.Message)
			if err != nil {
				return err
			}
			if got != id {
				return inbox.ErrConflict
			}
			err = verifyDeliveryJob(ctx, tx, spec)
			if errors.Is(err, pgx.ErrNoRows) {
				return inbox.ErrConflict
			}
			return err
		})
	})
}

const (
	deliveryIdentitySQL = `d.source_kind=@source_kind AND d.source_id::text=@source_id AND d.template_name=@template_name AND d.template_version=@template_version`
	deliveryKeySQL      = ` FROM app.mail_deliveries d WHERE d.delivery_key=@delivery_key`
)

func deliveryArgs(spec mailenqueue.Spec) pgx.StrictNamedArgs {
	return pgx.StrictNamedArgs{
		"delivery_key":     spec.DeliveryKey,
		"source_kind":      spec.SourceKind,
		"source_id":        spec.SourceID,
		"template_name":    spec.TemplateName,
		"template_version": spec.TemplateVersion,
	}
}

func checkDuplicateDelivery(ctx context.Context, tx pgx.Tx, spec mailenqueue.Spec) error {
	var same bool
	err := tx.QueryRow(ctx, "SELECT "+deliveryIdentitySQL+deliveryKeySQL, deliveryArgs(spec)).Scan(&same)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !same) {
		return inbox.ErrConflict
	}
	return err
}

func verifyDeliveryJob(ctx context.Context, tx pgx.Tx, spec mailenqueue.Spec) error {
	const query = "SELECT " + deliveryIdentitySQL + `, d.status <> 'pending' OR (
			SELECT CASE
				WHEN bool_or(j.state IN ('available','running','scheduled','retryable')) THEN true
				WHEN bool_and(j.state IN ('completed','cancelled','discarded')) THEN false
			END
			FROM app.river_job j
			WHERE j.kind=@kind AND j.queue=@queue AND j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		)` + deliveryKeySQL
	args := deliveryArgs(spec)
	args["kind"] = mailenqueue.Kind
	args["queue"] = mailenqueue.Queue
	var same bool
	var accounted *bool
	err := tx.QueryRow(ctx, query, args).Scan(&same, &accounted)
	switch {
	case err != nil:
		return err
	case !same:
		return inbox.ErrConflict
	case accounted == nil:
		return inbox.ErrUncertain
	case !*accounted:
		return ErrTerminalJob
	default:
		return nil
	}
}
