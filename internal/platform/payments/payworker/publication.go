package payworker

import (
	"bytes"
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

// SettlementPlan configures whether finalized payments record facts locally
// (LocalSettlement) or also publish outbox events (EventsSettlement), along
// with an optional in-transaction post-settlement callback.
type SettlementPlan struct {
	// AfterSettlementRecordedTx optionally runs inside the finalization transaction after app.payment_facts and any outbox row are inserted.
	AfterSettlementRecordedTx func(context.Context, pgx.Tx, Outcome) error
	publication               *Publication
}

// LocalSettlement returns a SettlementPlan that records app.payment_facts
// without outbox publication.
func LocalSettlement() SettlementPlan {
	return SettlementPlan{}
}

// EventsSettlement returns a SettlementPlan that atomically records
// app.payment_facts, an outbox River job, and app.payment_publications binding.
func EventsSettlement(publication Publication) SettlementPlan {
	return SettlementPlan{publication: &publication}
}

func (plan SettlementPlan) valid() bool {
	return plan.publication == nil || (outbox.ValidStream(plan.publication.Stream) && plan.publication.Encode != nil)
}

// CheckAccess verifies settlement mode, worker payment/dispute privileges, and
// fact/publication privileges required by plan on pool.
func (plan SettlementPlan) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	verifyMode, verifyFactStore := checkLocalMode, CheckFactAccess
	if plan.publication != nil {
		verifyMode, verifyFactStore = CheckEventsMode, CheckPublicationAccess
	}
	if err := verifyMode(ctx, pool); err != nil {
		return err
	}
	if err := CheckAccess(ctx, pool); err != nil {
		return err
	}
	return verifyFactStore(ctx, pool)
}

// DeclareJobs declares outbox.PublishEvent on r when plan publishes events.
func (plan SettlementPlan) DeclareJobs(r *jobs.Registry) {
	if plan.publication != nil {
		jobs.Declare[outbox.PublishEvent](r)
	}
}

// Publication defines the JetStream stream, event encoder, and relay verifier
// for payment settlement events.
type Publication struct {
	Stream string
	Encode func(Outcome) (event.Message, error)
	Verify func(Outcome, outbox.Publication) error
}

// Verifier returns a relay verification callback that validates stream
// membership, loads and verifies the bound app.payment_facts row via
// PublicationFact, and runs p.Verify. Returns nil if p is invalid.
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

// Recorder builds a SettlementRecorder implementing plan's local or event
// publication policy.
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
	return &SettlementRecorder{
		after: plan.AfterSettlementRecordedTx,
		publish: func(ctx context.Context, tx pgx.Tx, o Outcome) error {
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
			_, err = tx.Exec(ctx, insertPublicationSQL, o.EventID, recording.JobID, recording.Digest[:])
			return err
		},
	}, nil
}

const (
	insertPublicationSQL = `INSERT INTO app.payment_publications (event_id, job_id, binding_digest)
	VALUES ($1, $2, $3)`

	publicationReadSQL = `has_table_privilege('app.payment_publications', 'SELECT')
		AND NOT has_any_column_privilege('app.payment_publications', 'UPDATE')
		AND NOT has_table_privilege('app.payment_publications', 'DELETE,TRUNCATE')`

	publicationJobSQL     = `j.kind = '` + outbox.Kind + `' AND j.queue = '` + outbox.Queue + `'`
	publicationBindingSQL = `b.job_id = j.id AND b.event_id::text = j.args->>'event_id'`

	publicationAccessSQL = `SELECT ` + enqueue.InsertAccess + `
		AND ` + publicationReadSQL + `
		AND has_table_privilege('app.payment_publications', 'INSERT')`

	relayAccessSQL = `SELECT ` + publicationReadSQL + `
		AND has_table_privilege('app.payment_facts', 'SELECT')
		AND NOT EXISTS (
			SELECT FROM app.river_job j
			WHERE ` + publicationJobSQL + `
				AND ` + payenqueue.UnfinishedJobSQL + `
				AND NOT EXISTS (
					SELECT FROM app.payment_publications b
					JOIN app.payment_facts f USING (event_id)
					WHERE ` + publicationBindingSQL + `
				)
		)`

	verifyPublicationSQL = `SELECT EXISTS (
		SELECT FROM app.payment_publications b
		JOIN app.river_job j ON ` + publicationBindingSQL + `
		WHERE b.event_id = $1 AND ` + publicationJobSQL + `
	)`

	publicationFactSQL = `SELECT
		f.event_id::text,
		b.job_id,
		b.binding_digest,
		f.payment_id::text,
		f.tenant_id::text,
		f.reservation_id::text,
		f.order_id::text,
		f.outcome,
		COALESCE(f.provider_name, ''),
		COALESCE(f.provider_charge_id, ''),
		COALESCE(f.decline_code, ''),
		f.evidence_source,
		f.decided_at,
		(SELECT mode = $2 FROM app.settlement_mode) IS TRUE
	FROM app.payment_publications b
	JOIN app.payment_facts f USING (event_id)
	WHERE f.event_id = $1`
)

// CheckPublicationAccess verifies fact, River insert, and
// app.payment_publications SELECT/INSERT privileges for event-publishing workers.
func CheckPublicationAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := CheckFactAccess(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccessFor(ctx, pool, "payments_publication", publicationAccessSQL)
}

// CheckRelayAccess verifies events settlement mode, read-only access to
// app.payment_publications and app.payment_facts, and absence of unbound
// unfinished publish_event River jobs.
func CheckRelayAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := CheckEventsMode(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccessFor(ctx, pool, "payments_relay", relayAccessSQL)
}

func verifyPublicationTx(ctx context.Context, tx pgx.Tx, eventID string) error {
	var bound bool
	if err := tx.QueryRow(ctx, verifyPublicationSQL, eventID).Scan(&bound); err != nil {
		return err
	}
	if !bound {
		return jobs.ErrRegistry
	}
	return nil
}

// PublicationFact loads the immutable Outcome bound to pub in
// app.payment_publications and app.payment_facts, verifying events mode,
// matching River job ID, and matching envelope digest.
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
	err := pool.QueryRow(ctx, publicationFactSQL, pub.ID, paymentstate.SettlementEvents).Scan(
		&o.EventID,
		&recordedJobID,
		&digest,
		&o.PaymentID,
		&o.TenantID,
		&o.ReservationID,
		&o.OrderID,
		&o.Status,
		&o.ProviderName,
		&o.ProviderChargeID,
		&o.DeclineCode,
		&o.EvidenceSource,
		&o.DecidedAt,
		&events,
	)
	if err != nil {
		return Outcome{}, err
	}
	if !events || recordedJobID != pub.Ref.JobID || !bytes.Equal(digest, pub.Ref.Digest[:]) {
		return Outcome{}, outbox.ErrInvalid
	}
	return o, nil
}
