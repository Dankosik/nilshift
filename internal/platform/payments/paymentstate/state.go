// Package paymentstate defines the payment lifecycle state machine, current
// owner-visible reads, shared SQL predicates, and test-mode Stripe database
// verification checks.
package paymentstate

// Status is the persisted lifecycle state of a row in app.payments.
type Status string

const (
	// StatusPending indicates the payment was accepted and has not been dispatched to a provider.
	StatusPending Status = "pending"
	// StatusUncertain indicates dispatch started or timed out without confirmed provider status.
	StatusUncertain Status = "uncertain"
	// StatusProcessing indicates the provider accepted the payment asynchronously and polling/webhooks continue.
	StatusProcessing Status = "processing"
	// StatusSucceeded is the terminal state for a confirmed successful payment.
	StatusSucceeded Status = "succeeded"
	// StatusDeclined is the terminal state for a rejected or declined payment.
	StatusDeclined Status = "declined"
)

// IsFinal reports whether s is a terminal payment status (StatusSucceeded or
// StatusDeclined).
func (s Status) IsFinal() bool {
	return s == StatusSucceeded || s == StatusDeclined
}

// IsReconcilable reports whether s is an open post-dispatch status
// (StatusUncertain or StatusProcessing) eligible for provider status inquiry.
func (s Status) IsReconcilable() bool {
	return s == StatusUncertain || s == StatusProcessing
}

const (
	// Owner is the default database owner name for non-Stripe payment services.
	Owner = "payments"
	// ReviewCode is the last_error_code sentinel marking a payment for operator review.
	ReviewCode = "payment_review"
	// SettlementLocal selects local-only settlement fact recording in app.settlement_mode.
	SettlementLocal = "local"
	// SettlementEvents selects transactional outbox event publication in app.settlement_mode.
	SettlementEvents = "events"
)

// ReservationUniqueIndex names the unique (tenant_id, reservation_id) index on app.payments.
const ReservationUniqueIndex = "payments_reservation_unique_idx"

const (
	// PaymentInsertColumns lists the SQL-quoted columns producers may INSERT on app.payments.
	PaymentInsertColumns = `'payment_id','tenant_id','principal_id','reservation_id','order_id',
		'amount_minor','currency','payment_token','pay_by'`
	// PaymentUpdateColumns lists the SQL-quoted columns workers may UPDATE on app.payments.
	PaymentUpdateColumns = `'payment_token','status','dispatch_count','inquiry_count','uncertain_since',
		'poll_until','provider_name','provider_charge_id','decline_code','evidence_source',
		'outcome_event_id','last_error_code','river_job_id','finalized_at'`
)

// AcceptanceChecksSQL is a PostgreSQL boolean expression verifying app.payments
// column defaults and the unique reservation index.
const AcceptanceChecksSQL = initialPaymentDefaultsSQL + " AND " + reservationUniquenessSQL

const reservationUniquenessSQL = `EXISTS (
	SELECT FROM pg_catalog.pg_index i
	WHERE i.indrelid = 'app.payments'::regclass
		AND i.indexrelid = to_regclass('app.` + ReservationUniqueIndex + `')
		AND i.indisunique
		AND i.indisvalid
		AND i.indimmediate
		AND i.indpred IS NULL
		AND i.indnkeyatts = 2
		AND pg_get_indexdef(i.indexrelid, 1, false) = 'tenant_id'
		AND pg_get_indexdef(i.indexrelid, 2, false) = 'reservation_id'
)`

const initialPaymentDefaultsSQL = `(SELECT count(*) = 4
	FROM pg_catalog.pg_attribute a
	JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
	WHERE a.attrelid = 'app.payments'::regclass
		AND NOT a.attisdropped
		AND pg_get_expr(d.adbin, d.adrelid) = CASE a.attname
			WHEN 'status' THEN $$'pending'::text$$
			WHEN 'dispatch_count' THEN '0'
			WHEN 'inquiry_count' THEN '0'
			WHEN 'created_at' THEN 'clock_timestamp()'
		END)`

const (
	// ReconcilableStatusSQL matches app.payments rows (aliased p) eligible for status inquiry.
	ReconcilableStatusSQL = "p.status IN ('" + string(StatusUncertain) + "', '" + string(StatusProcessing) + "')"
	// LockForReconciliationSQL locks a reconcilable app.payments row FOR UPDATE by payment_id ($1).
	LockForReconciliationSQL = "SELECT FROM app.payments p WHERE payment_id = $1 AND " + ReconcilableStatusSQL + " FOR UPDATE"
	// HasDisputeSQL checks whether an app.payment_disputes row exists for payment p.
	HasDisputeSQL = `EXISTS (SELECT FROM app.payment_disputes d WHERE d.payment_id = p.payment_id)`
	// NoDisputeSQL checks that no app.payment_disputes row exists for payment p.
	NoDisputeSQL = `NOT ` + HasDisputeSQL
)
