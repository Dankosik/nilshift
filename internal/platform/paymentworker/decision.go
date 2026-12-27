package payworker

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

type DecisionKind string

const (
	DecisionReady          DecisionKind = "ready"
	DecisionApplied        DecisionKind = "applied"
	DecisionAlreadyApplied DecisionKind = "already_applied"
	DecisionStale          DecisionKind = "stale"
	DecisionInsufficient   DecisionKind = "insufficient"
	DecisionConflict       DecisionKind = "conflict"
	DecisionBlocked        DecisionKind = "blocked"
)

type Decision struct {
	Kind               DecisionKind
	EventID            string
	insufficientReason reasonError
	pollAfter          time.Duration
	pollUntil          time.Time
}

func (decision Decision) NewlyFinalized() bool {
	return decision.Kind == DecisionApplied && decision.EventID != ""
}

func ApplyInquiryTx(ctx context.Context, tx pgx.Tx, paymentID string, result ChargeResult, onSettled OnSettledTx) (Decision, error) {
	return applyTx(ctx, tx, paymentID, result, providerWrite(inquiryAttempt), onSettled)
}

func ApplyExecutionTx(ctx context.Context, tx pgx.Tx, paymentID string, result ChargeResult, onSettled OnSettledTx, jobID int64, evidenceSource string) (Decision, error) {
	if jobID <= 0 || (evidenceSource != EvidenceProviderDirect && evidenceSource != EvidenceProviderInquiry) {
		return Decision{}, ErrRejected
	}
	write := providerWrite(attemptKind(evidenceSource))
	write.jobID = &jobID
	return applyTx(ctx, tx, paymentID, result, write, onSettled)
}

type lockedPayment struct {
	dispatchSnapshot
	underReview                              bool
	provider, chargeID, declineCode, eventID string
}

func lockPayment(ctx context.Context, tx pgx.Tx, id string) (lockedPayment, error) {
	var p lockedPayment
	err := tx.QueryRow(ctx, `SELECT status, dispatch_count, last_error_code IS NOT DISTINCT FROM $2,
		COALESCE(provider_name,''), COALESCE(provider_charge_id,''), COALESCE(decline_code,''), COALESCE(outcome_event_id::text,'')
		FROM app.payments WHERE payment_id=$1 FOR UPDATE`, id, paymentstate.ReviewCode).Scan(
		&p.status, &p.dispatchCount, &p.underReview, &p.provider, &p.chargeID, &p.declineCode, &p.eventID)
	return p, err
}

func AssessInquiryAndRecordDisputeTx(ctx context.Context, tx pgx.Tx, id string, res ChargeResult) (Decision, error) {
	if tx == nil {
		return Decision{}, jobs.ErrRegistry
	}
	p, err := lockPayment(ctx, tx, id)
	if err != nil {
		return Decision{}, err
	}
	var disputed bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$1)", id).Scan(&disputed); err != nil {
		return Decision{}, err
	}
	if disputed {
		return Decision{Kind: DecisionBlocked}, nil
	}
	write := providerWrite(inquiryAttempt)
	kind := p.decide(res, write)
	switch kind {
	case DecisionConflict:
		if err := disputeTx(ctx, tx, id, res, write, p.eventID); err != nil {
			return Decision{}, err
		}
	case DecisionAlreadyApplied:
		var confirmed bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.payment_facts WHERE payment_id=$1 AND event_id=$2
 AND outcome=$3 AND provider_name=$4 AND provider_charge_id=$5)`, id, p.eventID, p.status, p.provider, p.chargeID).Scan(&confirmed)
		if err != nil {
			return Decision{}, err
		}
		if !confirmed {
			return Decision{Kind: DecisionInsufficient, insufficientReason: ErrInvalidReply}, nil
		}
	case DecisionApplied:
		kind = DecisionReady
	case DecisionInsufficient:
		return Decision{Kind: kind, EventID: p.eventID, insufficientReason: insufficientReason(res)}, nil
	default:
	}
	return Decision{Kind: kind, EventID: p.eventID}, nil
}

func applyTx(ctx context.Context, tx pgx.Tx, id string, res ChargeResult, write settlementWrite, onSettled OnSettledTx) (Decision, error) {
	if tx == nil || onSettled == nil {
		return Decision{}, jobs.ErrRegistry
	}
	p, err := lockPayment(ctx, tx, id)
	if err != nil {
		return Decision{}, err
	}
	if p.underReview {
		var disputed bool
		err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$1)", id).Scan(&disputed)
		if err != nil {
			return Decision{}, err
		}
		if disputed {
			return Decision{Kind: DecisionBlocked}, nil
		}
	}
	kind := p.decide(res, write)
	decision := Decision{Kind: kind, EventID: p.eventID}
	switch kind {
	case DecisionConflict:
		err = disputeTx(ctx, tx, id, res, write, p.eventID)
	case DecisionInsufficient:
		decision.insufficientReason = insufficientReason(res)
		if write.jobID != nil && !p.underReview && p.eventID == "" {
			_, err = tx.Exec(ctx, `UPDATE app.payments SET inquiry_count=inquiry_count+$2,
				last_error_code=$3, river_job_id=$4 WHERE payment_id=$1`, id, write.inquiryIncrement, string(decision.insufficientReason), write.jobID)
		}
	case DecisionApplied:
		if res.Status == StatusProcessing {
			decision.pollAfter = res.PollAfter
			decision.pollUntil, err = processingTx(ctx, tx, id, res, write)
		} else {
			decision.EventID, err = finalizeTx(ctx, tx, id, res, write, onSettled)
		}
	default:
	}
	if err != nil {
		return Decision{}, err
	}
	return decision, nil
}

func (p lockedPayment) decide(res ChargeResult, write settlementWrite) DecisionKind {
	if write.evidenceSource == EvidencePreSendRejected {
		if p.status != paymentstate.StatusPending || p.dispatchCount != 0 || p.dispatchSnapshot != write.preSendSnapshot || p.underReview || p.eventID != "" {
			return DecisionStale
		}
		return DecisionApplied
	}
	switch res.Status {
	case StatusProcessing, StatusSucceeded:
		if res.DeclineCode != "" || !ValidProviderProof(res.ProviderName, res.ProviderChargeID) {
			return DecisionInsufficient
		}
	case StatusDeclined:
		if !ValidProviderProof(res.ProviderName, res.ProviderChargeID) || !strict.CleanBounded(res.DeclineCode, MaxDeclineCodeBytes) {
			return DecisionInsufficient
		}
	case StatusConflict:
		if res.DeclineCode != "" || !ValidProviderName(res.ProviderName) ||
			(res.ProviderChargeID != "" && !strict.CleanBounded(res.ProviderChargeID, MaxProviderChargeIDBytes)) {
			return DecisionInsufficient
		}
		return DecisionConflict
	default:
		return DecisionInsufficient
	}
	matches := p.provider == res.ProviderName && p.chargeID == res.ProviderChargeID
	if p.eventID != "" {
		if !matches {
			return DecisionConflict
		}
		if res.Status == StatusProcessing {
			return DecisionStale
		}
		if p.status == paymentstate.Status(res.Status) && p.declineCode == res.DeclineCode {
			return DecisionAlreadyApplied
		}
		return DecisionConflict
	}
	if p.status == paymentstate.StatusProcessing && !matches {
		return DecisionConflict
	}
	return DecisionApplied
}

func disputeTx(ctx context.Context, tx pgx.Tx, id string, res ChargeResult, write settlementWrite, eventID string) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_disputes
		(payment_id, outcome_event_id, observed_status, provider_name, provider_charge_id, decline_code, evidence_source)
		VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (payment_id) DO NOTHING`,
		id, nullableText(eventID), string(res.Status), res.ProviderName, nullableText(res.ProviderChargeID),
		nullableText(res.DeclineCode), write.evidenceSource)
	if err != nil || eventID != "" {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.payments SET last_error_code=$2, inquiry_count=inquiry_count+$3
		WHERE payment_id=$1`, id, paymentstate.ReviewCode, write.inquiryIncrement)
	return err
}

func processingTx(ctx context.Context, tx pgx.Tx, id string, res ChargeResult, write settlementWrite) (time.Time, error) {
	var deadline, dbNow time.Time
	var underReview bool
	err := tx.QueryRow(ctx, `UPDATE app.payments
		SET status = 'processing', payment_token = NULL, inquiry_count = inquiry_count + @inquiry_increment,
			provider_name = @provider_name, provider_charge_id = @provider_charge_id,
			poll_until = CASE
				WHEN last_error_code = @review THEN poll_until
				WHEN status = 'processing' THEN COALESCE(poll_until, pay_by)
				WHEN @bridge THEN pay_by
				ELSE clock_timestamp() + interval '15 minutes'
			END,
			last_error_code = CASE WHEN last_error_code = @review THEN last_error_code END,
			river_job_id = CASE WHEN last_error_code = @review THEN river_job_id ELSE COALESCE(@river_job_id, river_job_id) END
		WHERE payment_id = @payment_id
		RETURNING COALESCE(poll_until, pay_by), clock_timestamp(), last_error_code IS NOT DISTINCT FROM @review`, pgx.StrictNamedArgs{
		"payment_id":         id,
		"provider_name":      res.ProviderName,
		"provider_charge_id": res.ProviderChargeID,
		"river_job_id":       write.jobID,
		"inquiry_increment":  write.inquiryIncrement,
		"review":             paymentstate.ReviewCode,
		"bridge":             write.bridge,
	}).Scan(&deadline, &dbNow, &underReview)
	if err != nil || write.jobID == nil || underReview {
		return time.Time{}, err
	}
	return time.Now().Add(deadline.Sub(dbNow)), nil
}

func finalizeTx(ctx context.Context, tx pgx.Tx, id string, res ChargeResult, write settlementWrite, onSettled OnSettledTx) (string, error) {
	o := Outcome{
		EventID: uuid.NewV7().String(), PaymentID: id, Status: res.Status, ProviderName: res.ProviderName,
		ProviderChargeID: res.ProviderChargeID, DeclineCode: res.DeclineCode, EvidenceSource: write.evidenceSource,
		DecidedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	err := tx.QueryRow(ctx, `UPDATE app.payments
		SET status = @status, payment_token = NULL, provider_name = @provider_name,
			inquiry_count = inquiry_count + @inquiry_increment,
			provider_charge_id = @provider_charge_id, decline_code = @decline_code,
			evidence_source = @evidence_source, outcome_event_id = @outcome_event_id,
			last_error_code = NULL, river_job_id = COALESCE(@river_job_id, river_job_id), finalized_at = @finalized_at
		WHERE payment_id = @payment_id
		RETURNING tenant_id::text, reservation_id::text, order_id::text`, pgx.StrictNamedArgs{
		"status":             string(o.Status),
		"inquiry_increment":  write.inquiryIncrement,
		"provider_name":      nullableText(o.ProviderName),
		"provider_charge_id": nullableText(o.ProviderChargeID),
		"decline_code":       nullableText(o.DeclineCode),
		"evidence_source":    o.EvidenceSource,
		"outcome_event_id":   o.EventID,
		"river_job_id":       write.jobID,
		"finalized_at":       o.DecidedAt,
		"payment_id":         o.PaymentID,
	}).Scan(&o.TenantID, &o.ReservationID, &o.OrderID)
	if err != nil {
		return "", err
	}
	if err := onSettled(ctx, tx, o); err != nil {
		return "", err
	}
	var mode string
	if err := tx.QueryRow(ctx, `SELECT mode FROM app.settlement_mode WHERE EXISTS (
        SELECT FROM app.payment_facts WHERE event_id=$1 AND payment_id=$2)`, o.EventID, id).Scan(&mode); err != nil {
		return "", err
	}
	switch mode {
	case paymentstate.SettlementEvents:
		var bound bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.payment_publications b
            JOIN app.river_job j ON j.id=b.job_id WHERE b.event_id=$1 AND j.kind='publish_event_v1'
            AND j.queue='publish' AND j.args->>'event_id'=b.event_id::text)`, o.EventID).Scan(&bound); err != nil {
			return "", err
		}
		if !bound {
			return "", jobs.ErrRegistry
		}
	case paymentstate.SettlementLocal:
	default:
		return "", jobs.ErrRegistry
	}
	return o.EventID, nil
}
