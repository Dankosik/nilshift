package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/postgres"
)

const (
	PersistTimeout                = 1500 * time.Millisecond
	defaultProcessingPollInterval = 30 * time.Second
)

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

type settlementWrite struct {
	evidenceSource   string
	inquiryIncrement int64
	jobID            *int64
	verifyTx         func(context.Context, pgx.Tx) error
}

type ProviderAttempt string

const (
	DirectAttempt  ProviderAttempt = EvidenceProviderDirect
	InquiryAttempt ProviderAttempt = EvidenceProviderInquiry
)

func providerWrite(attempt ProviderAttempt, jobID *int64) settlementWrite {
	write := settlementWrite{evidenceSource: string(attempt), jobID: jobID}
	if attempt == InquiryAttempt {
		write.inquiryIncrement = 1
	}
	return write
}

func (s settlement) persist(ctx context.Context, id string, res ChargeResult, write settlementWrite) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PersistTimeout)
	defer cancel()
	var decision Decision
	err := postgres.Transact(persistCtx, s.pool, func(tx pgx.Tx) error {
		if write.verifyTx != nil {
			if err := write.verifyTx(persistCtx, tx); err != nil {
				return err
			}
		}
		var err error
		decision, err = applyTx(persistCtx, tx, id, res, write, s.record)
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

func (decision Decision) JobResult() error {
	switch decision.Kind {
	case DecisionConflict, DecisionBlocked:
		return river.JobCancel(ErrInvalidReply)
	case DecisionInsufficient:
		return decision.insufficientReason
	default:
		if remaining := time.Until(decision.pollUntil); remaining > 0 {
			delay := decision.pollAfter
			if delay <= 0 {
				delay = defaultProcessingPollInterval
			}
			return river.JobSnooze(min(delay, remaining))
		}
		return nil
	}
}

func insufficientReason(res ChargeResult) reasonError {
	if res.Status == StatusInsufficient {
		return ErrUnconfirmed
	}
	return ErrInvalidReply
}
