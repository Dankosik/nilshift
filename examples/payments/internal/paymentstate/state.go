package paymentstate

type Status string

const (
	StatusPending    Status = "pending"
	StatusUncertain  Status = "uncertain"
	StatusProcessing Status = "processing"
	StatusSucceeded  Status = "succeeded"
	StatusDeclined   Status = "declined"
)

const ReviewCode = "payment_review"

const OverdueSQL = `COALESCE(p.poll_until,p.pay_by) <= now()
	AND NOT EXISTS (SELECT FROM app.river_job j WHERE j.id=p.river_job_id
		AND j.state NOT IN ('discarded','cancelled','completed'))`

const (
	SettlementLocal  = "local"
	SettlementEvents = "events"
)
