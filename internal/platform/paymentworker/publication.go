package payworker

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

type SettlementPlan struct {
	publication *Publication
}

func LocalSettlement() SettlementPlan {
	return SettlementPlan{}
}

func EventsSettlement(publication Publication) SettlementPlan {
	return SettlementPlan{publication: &publication}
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
		jobs.DeclareKind[outbox.PublishEventV1](r, outbox.Queue)
	}
}

type Publication struct {
	Stream string
	Encode func(Outcome) (event.Message, error)
}

func (plan SettlementPlan) Recorder() (SettlementRecorder, error) {
	if plan.publication == nil {
		return RecordFactTx, nil
	}
	p := *plan.publication
	if !outbox.ValidDestination(p.Stream) || p.Encode == nil {
		return nil, jobs.ErrRegistry
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, o Outcome) error {
		msg, err := p.Encode(o)
		if err != nil {
			return err
		}
		if err := RecordFactTx(ctx, tx, o); err != nil {
			return err
		}
		recording, err := outbox.Record(ctx, tx, client, p.Stream, msg)
		if err != nil {
			return err
		}
		if recording.EventID != o.EventID {
			return outbox.ErrInvalid
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.payment_publications(event_id,job_id,binding_digest) VALUES ($1,$2,$3)`, o.EventID, recording.JobID, recording.BindingDigest[:])
		return err
	}, nil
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
 WHERE `+publicationJobSQL+` AND `+paymentstate.UnfinishedJobSQL+`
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

func PublicationFact(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) (Outcome, error) {
	if !strict.ValidUUID(pub.EventID) {
		return Outcome{}, outbox.ErrInvalid
	}
	var o Outcome
	var recordedJobID int64
	var digest []byte
	var events bool
	err := pool.QueryRow(ctx, `SELECT f.event_id::text, b.job_id, b.binding_digest,
 f.payment_id::text,f.tenant_id::text,f.reservation_id::text,f.order_id::text,f.outcome,
 COALESCE(f.provider_name,''),COALESCE(f.provider_charge_id,''),COALESCE(f.decline_code,''),
 f.evidence_source,f.decided_at,(SELECT mode=$2 FROM app.settlement_mode) IS TRUE
 FROM app.payment_publications b JOIN app.payment_facts f USING(event_id) WHERE f.event_id=$1`, pub.EventID, paymentstate.SettlementEvents).Scan(
		&o.EventID, &recordedJobID, &digest, &o.PaymentID, &o.TenantID, &o.ReservationID, &o.OrderID, &o.Status, &o.ProviderName, &o.ProviderChargeID, &o.DeclineCode, &o.EvidenceSource, &o.DecidedAt, &events)
	if err != nil {
		return Outcome{}, err
	}
	if !events {
		return Outcome{}, outbox.ErrInvalid
	}
	r, err := outbox.RestoreRecording(o.EventID, recordedJobID, digest)
	if err != nil {
		return Outcome{}, err
	}
	if err := r.Match(jobID, pub); err != nil {
		return Outcome{}, err
	}
	return o, nil
}
