package paymentstate

type Status string

const (
	StatusPending    Status = "pending"
	StatusUncertain  Status = "uncertain"
	StatusProcessing Status = "processing"
	StatusSucceeded  Status = "succeeded"
	StatusDeclined   Status = "declined"
)

func (s Status) IsFinal() bool {
	return s == StatusSucceeded || s == StatusDeclined
}

const (
	Owner            = "payments"
	ReviewCode       = "payment_review"
	SettlementLocal  = "local"
	SettlementEvents = "events"
)

const ReservationUniqueIndex = "payments_reservation_unique_idx"

const (
	PaymentInsertColumns = `'payment_id','tenant_id','principal_id','reservation_id','order_id',
		'amount_minor','currency','payment_token','pay_by'`
	PaymentUpdateColumns = `'payment_token','status','dispatch_count','inquiry_count','uncertain_since',
		'poll_until','provider_name','provider_charge_id','decline_code','evidence_source',
		'outcome_event_id','last_error_code','river_job_id','finalized_at'`
)

const AcceptanceChecksSQL = initialPaymentDefaultsSQL + " AND " + reservationUniquenessSQL

const reservationUniquenessSQL = `EXISTS (
	SELECT FROM pg_catalog.pg_index i
	WHERE i.indrelid = 'app.payments'::regclass
		AND i.indexrelid = to_regclass('app.` + ReservationUniqueIndex + `')
		AND i.indisunique AND i.indisvalid AND i.indimmediate AND i.indpred IS NULL
		AND i.indnkeyatts = 2
		AND pg_get_indexdef(i.indexrelid, 1, false) = 'tenant_id'
		AND pg_get_indexdef(i.indexrelid, 2, false) = 'reservation_id'
)`

const initialPaymentDefaultsSQL = `(SELECT count(*)=4
	FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
	WHERE a.attrelid='app.payments'::regclass AND NOT a.attisdropped
	AND pg_get_expr(d.adbin,d.adrelid) = CASE a.attname
		WHEN 'status' THEN $$'pending'::text$$
		WHEN 'dispatch_count' THEN '0'
		WHEN 'inquiry_count' THEN '0'
		WHEN 'created_at' THEN 'clock_timestamp()'
	END)`

const (
	ReconcilableStatusSQL    = "p.status IN ('" + string(StatusUncertain) + "', '" + string(StatusProcessing) + "')"
	LockForReconciliationSQL = "SELECT FROM app.payments p WHERE payment_id=$1 AND " + ReconcilableStatusSQL + " FOR UPDATE"
	HasDisputeSQL            = `EXISTS (SELECT FROM app.payment_disputes d WHERE d.payment_id = p.payment_id)`
	NoDisputeSQL             = `NOT ` + HasDisputeSQL
)
