package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

// PersistTimeout is the detached database write budget reserved for persisting
// settlement decisions after a provider call completes.
const PersistTimeout = 1500 * time.Millisecond

type settlement struct {
	pool        *pgxpool.Pool
	record      *SettlementRecorder
	status      func(context.Context, Inquiry) (ChargeResult, bool, error)
	callTimeout time.Duration
}

func (w *Worker) settlement() settlement {
	return settlement{
		pool: w.Pool, record: w.Recorder,
		status: w.Gateway.Status, callTimeout: cmp.Or(w.CallTimeout, defaultCallTimeout),
	}
}

func inquire[T any](ctx context.Context, timeout time.Duration, expected Inquiry, status func(context.Context, Inquiry) (T, bool, error)) (T, bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return status(callCtx, expected)
}

// ProviderAttempt distinguishes direct charge responses from subsequent status
// inquiry results when recording evidence on app.payments.
type ProviderAttempt string

const (
	// DirectAttempt records evidence obtained directly from a charge or confirmation call.
	DirectAttempt ProviderAttempt = EvidenceProviderDirect
	// InquiryAttempt records evidence obtained from a provider status inquiry and increments inquiry_count.
	InquiryAttempt ProviderAttempt = EvidenceProviderInquiry
)

// ApplyInquiryTx applies an out-of-band provider status inquiry result (such
// as from a webhook worker) to paymentID inside tx without binding a
// settlement River job ID.
func ApplyInquiryTx(ctx context.Context, tx pgx.Tx, paymentID string, result ChargeResult, record *SettlementRecorder) (Decision, error) {
	return providerWrite(paymentID, result, InquiryAttempt, nil).applyTx(ctx, tx, record)
}

// RejectBeforeDispatchTx finalizes an undispatched pending payment as declined
// with EvidencePreSendRejected and reason code inside tx.
func RejectBeforeDispatchTx(ctx context.Context, tx pgx.Tx, paymentID string, jobID int64, code string, record *SettlementRecorder) error {
	if jobID <= 0 || !strict.CleanBounded(code, MaxDeclineCodeBytes) {
		return ErrRejected
	}
	_, err := preSendRejection(paymentID, jobID, code).applyTx(ctx, tx, record)
	return err
}

// ApplyProviderResultForJobTx applies a DirectAttempt or InquiryAttempt result
// for River jobID to paymentID inside tx, advancing status, recording
// app.payment_facts or app.payment_disputes, and returning the Decision.
func ApplyProviderResultForJobTx(
	ctx context.Context, tx pgx.Tx, paymentID string, result ChargeResult,
	record *SettlementRecorder, jobID int64, attempt ProviderAttempt,
) (Decision, error) {
	if jobID <= 0 || (attempt != DirectAttempt && attempt != InquiryAttempt) {
		return Decision{}, ErrRejected
	}
	return providerWrite(paymentID, result, attempt, &jobID).applyTx(ctx, tx, record)
}

type settlementWrite struct {
	paymentID        string
	result           ChargeResult
	evidenceSource   string
	inquiryIncrement int64
	jobID            *int64
	verifyTx         func(context.Context, pgx.Tx) error
}

func providerWrite(id string, result ChargeResult, attempt ProviderAttempt, jobID *int64) settlementWrite {
	write := settlementWrite{paymentID: id, result: result, evidenceSource: string(attempt), jobID: jobID}
	if attempt == InquiryAttempt {
		write.inquiryIncrement = 1
	}
	return write
}

func preSendRejection(id string, jobID int64, code string) settlementWrite {
	return settlementWrite{
		paymentID:      id,
		result:         ChargeResult{Status: StatusDeclined, DeclineCode: code},
		evidenceSource: EvidencePreSendRejected,
		jobID:          &jobID,
	}
}

func (s settlement) persist(parent context.Context, write settlementWrite) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), PersistTimeout)
	defer cancel()
	var decision Decision
	err := postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		decision, err = write.applyTx(ctx, tx, s.record)
		return err
	})
	if err != nil {
		return err
	}
	if write.jobID == nil && decision.Kind == DecisionInsufficient {
		return river.JobCancel(decision.insufficientReason)
	}
	return decision.JobResult()
}

func (write settlementWrite) applyTx(ctx context.Context, tx pgx.Tx, record *SettlementRecorder) (Decision, error) {
	if tx == nil || record == nil {
		return Decision{}, jobs.ErrRegistry
	}
	if write.verifyTx != nil {
		if err := write.verifyTx(ctx, tx); err != nil {
			return Decision{}, err
		}
	}
	p, err := lockPayment(ctx, tx, write.paymentID)
	if err != nil {
		return Decision{}, err
	}
	decision := Decision{Kind: p.decide(write.result, write.evidenceSource), EventID: p.eventID}
	switch decision.Kind {
	case DecisionBlocked:
		return Decision{Kind: DecisionBlocked}, nil
	case DecisionConflict:
		err = write.disputeTx(ctx, tx, p.eventID)
	case DecisionInsufficient:
		decision.insufficientReason = insufficientReason(write.result)
		err = write.recordInsufficientTx(ctx, tx, p, decision.insufficientReason)
	case decisionReady:
		if write.result.Status == StatusProcessing {
			decision.pollAfter = write.result.PollAfter
			decision.pollUntil, err = write.processingTx(ctx, tx)
		} else {
			decision.EventID, err = write.finalizeTx(ctx, tx, record)
		}
		decision.Kind = DecisionApplied
	default:
		return decision, nil
	}
	if err != nil {
		return Decision{}, err
	}
	return decision, nil
}
