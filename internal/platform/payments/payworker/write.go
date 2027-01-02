package payworker

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/payments/paymentstate"
)

const (
	lockPaymentSQL = `SELECT
		status,
		dispatch_count,
		last_error_code IS NOT DISTINCT FROM $2,
		COALESCE(provider_name, ''),
		COALESCE(provider_charge_id, ''),
		COALESCE(decline_code, ''),
		COALESCE(outcome_event_id::text, '')
	FROM app.payments
	WHERE payment_id = $1
	FOR UPDATE`

	hasDisputeByPaymentSQL = `SELECT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id = $1)`

	recordInsufficientWithJobSQL = `UPDATE app.payments
	SET inquiry_count = inquiry_count + $2,
		last_error_code = $3,
		river_job_id = $4
	WHERE payment_id = $1`

	incrementInquirySQL = `UPDATE app.payments
	SET inquiry_count = inquiry_count + $2
	WHERE payment_id = $1`

	insertDisputeSQL = `INSERT INTO app.payment_disputes (
		payment_id, outcome_event_id, observed_status,
		provider_name, provider_charge_id, decline_code, evidence_source
	)
	VALUES ($1, $2, $3, $4, $5, $6, $7)
	ON CONFLICT (payment_id) DO NOTHING`

	markDisputedOpenSQL = `UPDATE app.payments
	SET last_error_code = $2,
		inquiry_count = inquiry_count + $3
	WHERE payment_id = $1`

	updateProcessingSQL = `UPDATE app.payments
	SET status = 'processing',
		payment_token = NULL,
		inquiry_count = inquiry_count + @inquiry_increment,
		provider_name = @provider_name,
		provider_charge_id = @provider_charge_id,
		poll_until = CASE
			WHEN last_error_code = @review THEN poll_until
			WHEN status = 'processing' THEN COALESCE(poll_until, pay_by)
			ELSE clock_timestamp() + interval '15 minutes'
		END,
		last_error_code = CASE
			WHEN last_error_code = @review THEN last_error_code
		END,
		river_job_id = CASE
			WHEN last_error_code = @review THEN river_job_id
			ELSE COALESCE(@river_job_id, river_job_id)
		END
	WHERE payment_id = @payment_id
	RETURNING COALESCE(poll_until, pay_by), clock_timestamp(), last_error_code IS NOT DISTINCT FROM @review`

	finalizePaymentSQL = `UPDATE app.payments
	SET status = @status,
		payment_token = NULL,
		provider_name = @provider_name,
		inquiry_count = inquiry_count + @inquiry_increment,
		provider_charge_id = @provider_charge_id,
		decline_code = @decline_code,
		evidence_source = @evidence_source,
		outcome_event_id = @outcome_event_id,
		last_error_code = NULL,
		river_job_id = COALESCE(@river_job_id, river_job_id),
		finalized_at = decision.at
	FROM (SELECT clock_timestamp() AS at) decision
	WHERE payment_id = @payment_id
	RETURNING tenant_id::text, reservation_id::text, order_id::text, decision.at`
)

func lockPayment(ctx context.Context, tx pgx.Tx, id string) (lockedPayment, error) {
	var p lockedPayment
	err := tx.QueryRow(ctx, lockPaymentSQL, id, paymentstate.ReviewCode).Scan(
		&p.status,
		&p.dispatchCount,
		&p.underReview,
		&p.provider,
		&p.chargeID,
		&p.declineCode,
		&p.eventID,
	)
	if err != nil {
		return lockedPayment{}, err
	}
	if err := tx.QueryRow(ctx, hasDisputeByPaymentSQL, id).Scan(&p.disputed); err != nil {
		return lockedPayment{}, err
	}
	return p, nil
}

func (write settlementWrite) recordInsufficientTx(ctx context.Context, tx pgx.Tx, p lockedPayment, reason reasonError) error {
	if write.jobID != nil && !p.underReview {
		_, err := tx.Exec(ctx, recordInsufficientWithJobSQL,
			write.paymentID, write.inquiryIncrement, string(reason), write.jobID)
		return err
	}
	if write.inquiryIncrement == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, incrementInquirySQL, write.paymentID, write.inquiryIncrement)
	return err
}

func (write settlementWrite) disputeTx(ctx context.Context, tx pgx.Tx, eventID string) error {
	res := write.result
	_, err := tx.Exec(ctx, insertDisputeSQL,
		write.paymentID,
		nullableText(eventID),
		string(res.Status),
		res.ProviderName,
		nullableText(res.ProviderChargeID),
		nullableText(res.DeclineCode),
		write.evidenceSource,
	)
	if err != nil || eventID != "" {
		return err
	}
	_, err = tx.Exec(ctx, markDisputedOpenSQL, write.paymentID, paymentstate.ReviewCode, write.inquiryIncrement)
	return err
}

func (write settlementWrite) processingTx(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var deadline, dbNow time.Time
	var underReview bool
	err := tx.QueryRow(ctx, updateProcessingSQL, pgx.StrictNamedArgs{
		"payment_id":         write.paymentID,
		"provider_name":      write.result.ProviderName,
		"provider_charge_id": write.result.ProviderChargeID,
		"river_job_id":       write.jobID,
		"inquiry_increment":  write.inquiryIncrement,
		"review":             paymentstate.ReviewCode,
	}).Scan(&deadline, &dbNow, &underReview)
	if err != nil || write.jobID == nil || underReview {
		return time.Time{}, err
	}
	return time.Now().Add(deadline.Sub(dbNow)), nil
}

func (write settlementWrite) finalizeTx(ctx context.Context, tx pgx.Tx, record *SettlementRecorder) (string, error) {
	o := Outcome{
		EventID:          uuid.NewV7().String(),
		PaymentID:        write.paymentID,
		Status:           write.result.Status,
		ProviderName:     write.result.ProviderName,
		ProviderChargeID: write.result.ProviderChargeID,
		DeclineCode:      write.result.DeclineCode,
		EvidenceSource:   write.evidenceSource,
	}
	err := tx.QueryRow(ctx, finalizePaymentSQL, pgx.StrictNamedArgs{
		"status":             string(o.Status),
		"inquiry_increment":  write.inquiryIncrement,
		"provider_name":      nullableText(o.ProviderName),
		"provider_charge_id": nullableText(o.ProviderChargeID),
		"decline_code":       nullableText(o.DeclineCode),
		"evidence_source":    o.EvidenceSource,
		"outcome_event_id":   o.EventID,
		"river_job_id":       write.jobID,
		"payment_id":         o.PaymentID,
	}).Scan(&o.TenantID, &o.ReservationID, &o.OrderID, &o.DecidedAt)
	if err != nil {
		return "", err
	}
	if err := record.recordTx(ctx, tx, o); err != nil {
		return "", err
	}
	return o.EventID, nil
}
