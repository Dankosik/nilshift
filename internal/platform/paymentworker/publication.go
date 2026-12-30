package payworker

import (
	"bytes"
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

type SettlementPlan struct {
	AfterSettlementRecordedTx func(context.Context, pgx.Tx, Outcome) error
	publication               *Publication
}

func LocalSettlement() SettlementPlan {
	return SettlementPlan{}
}

func EventsSettlement(publication Publication) SettlementPlan {
	return SettlementPlan{publication: &publication}
}

func (plan SettlementPlan) valid() bool {
	return plan.publication == nil || (outbox.ValidStream(plan.publication.Stream) && plan.publication.Encode != nil)
}

func (plan SettlementPlan) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	mode, check := checkLocalMode, CheckFactAccess
	if plan.publication != nil {
		mode, check = CheckEventsMode, CheckPublicationAccess
	}
	if err := mode(ctx, pool); err != nil {
		return err
	}
	if err := CheckAccess(ctx, pool); err != nil {
		return err
	}
	return check(ctx, pool)
}

func (plan SettlementPlan) DeclareJobs(r *jobs.Registry) {
	if plan.publication != nil {
		jobs.Declare[outbox.PublishEvent](r)
	}
}

type Publication struct {
	Stream string
	Encode func(Outcome) (event.Message, error)
	Verify func(Outcome, outbox.Publication) error
}

func (p Publication) Verifier() func(context.Context, *pgxpool.Pool, outbox.Publication) error {
	if !outbox.ValidStream(p.Stream) || p.Verify == nil {
		return nil
	}
	return func(ctx context.Context, pool *pgxpool.Pool, pub outbox.Publication) error {
		if pub.Stream != p.Stream {
			return outbox.ErrInvalid
		}
		fact, err := PublicationFact(ctx, pool, pub)
		if err != nil {
			return err
		}
		if !fact.Valid() {
			return outbox.ErrInvalid
		}
		return p.Verify(fact, pub)
	}
}

func (plan SettlementPlan) Recorder() (*SettlementRecorder, error) {
	if plan.publication == nil {
		return &SettlementRecorder{after: plan.AfterSettlementRecordedTx}, nil
	}
	if !plan.valid() {
		return nil, jobs.ErrRegistry
	}
	p := *plan.publication
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &SettlementRecorder{after: plan.AfterSettlementRecordedTx, publish: func(ctx context.Context, tx pgx.Tx, o Outcome) error {
		msg, err := p.Encode(o)
		if err != nil {
			return err
		}
		recording, err := outbox.RecordTx(ctx, tx, client, p.Stream, msg)
		if err != nil {
			return err
		}
		if recording.EventID != o.EventID {
			return outbox.ErrInvalid
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.payment_publications(event_id,job_id,binding_digest) VALUES ($1,$2,$3)`, o.EventID, recording.JobID, recording.Digest[:])
		return err
	}}, nil
}

const publicationReadSQL = `has_table_privilege('app.payment_publications','SELECT')
 AND NOT has_any_column_privilege('app.payment_publications','UPDATE')
 AND NOT has_table_privilege('app.payment_publications','DELETE,TRUNCATE')`

const (
	publicationJobSQL     = `j.kind='` + outbox.Kind + `' AND j.queue='` + outbox.Queue + `'`
	publicationBindingSQL = `b.job_id=j.id AND b.event_id::text=j.args->>'event_id'`
)

func CheckPublicationAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := CheckFactAccess(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccessFor(ctx, pool, "payments_publication", "SELECT "+enqueue.InsertAccess+" AND "+publicationReadSQL+
		" AND has_table_privilege('app.payment_publications','INSERT')")
}

func CheckRelayAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := CheckEventsMode(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccessFor(ctx, pool, "payments_relay", "SELECT "+publicationReadSQL+`
 AND has_table_privilege('app.payment_facts','SELECT')
 AND NOT EXISTS (SELECT FROM app.river_job j
 WHERE `+publicationJobSQL+` AND `+payenqueue.UnfinishedJobSQL+`
 AND NOT EXISTS (SELECT FROM app.payment_publications b JOIN app.payment_facts f USING(event_id)
 WHERE `+publicationBindingSQL+`))`)
}

func verifyPublicationTx(ctx context.Context, tx pgx.Tx, eventID string) error {
	var bound bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.payment_publications b
            JOIN app.river_job j ON `+publicationBindingSQL+` WHERE b.event_id=$1 AND `+publicationJobSQL+`)`, eventID).Scan(&bound); err != nil {
		return err
	}
	if !bound {
		return jobs.ErrRegistry
	}
	return nil
}

func PublicationFact(ctx context.Context, pool *pgxpool.Pool, pub outbox.Publication) (Outcome, error) {
	if !strict.ValidUUID(pub.ID) {
		return Outcome{}, outbox.ErrInvalid
	}
	if pool == nil {
		return Outcome{}, postgres.ErrTarget
	}
	var o Outcome
	var recordedJobID int64
	var digest []byte
	var events bool
	err := pool.QueryRow(ctx, `SELECT f.event_id::text, b.job_id, b.binding_digest,
 f.payment_id::text,f.tenant_id::text,f.reservation_id::text,f.order_id::text,f.outcome,
 COALESCE(f.provider_name,''),COALESCE(f.provider_charge_id,''),COALESCE(f.decline_code,''),
 f.evidence_source,f.decided_at,(SELECT mode=$2 FROM app.settlement_mode) IS TRUE
 FROM app.payment_publications b JOIN app.payment_facts f USING(event_id) WHERE f.event_id=$1`, pub.ID, paymentstate.SettlementEvents).Scan(
		&o.EventID, &recordedJobID, &digest, &o.PaymentID, &o.TenantID, &o.ReservationID, &o.OrderID, &o.Status, &o.ProviderName, &o.ProviderChargeID, &o.DeclineCode, &o.EvidenceSource, &o.DecidedAt, &events)
	if err != nil {
		return Outcome{}, err
	}
	if !events {
		return Outcome{}, outbox.ErrInvalid
	}
	if recordedJobID != pub.Ref.JobID || !bytes.Equal(digest, pub.Ref.Digest[:]) {
		return Outcome{}, outbox.ErrInvalid
	}
	return o, nil
}
