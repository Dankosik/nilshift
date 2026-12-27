package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/postgres"
)

const (
	PersistTimeout                = 1500 * time.Millisecond
	defaultProcessingPollInterval = 30 * time.Second
)

type settlement struct {
	pool        *pgxpool.Pool
	record      SettlementRecorder
	status      func(context.Context, string) (ChargeResult, bool, error)
	callTimeout time.Duration
	bridge      bool
}

func (w *Worker) settlement() settlement {
	return settlement{
		pool: w.Pool, record: w.RecordSettlementTx, bridge: w.bridge,
		status: w.Gateway.Status, callTimeout: cmp.Or(w.CallTimeout, defaultCallTimeout),
	}
}

func (s settlement) inquire(ctx context.Context, paymentID string) (ChargeResult, bool, error) {
	return inquire(ctx, s.callTimeout, paymentID, s.status)
}

func inquire[T any](ctx context.Context, timeout time.Duration, paymentID string, status func(context.Context, string) (T, bool, error)) (T, bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return status(callCtx, paymentID)
}

type settlementWrite struct {
	evidenceSource   string
	inquiryIncrement int64
	jobID            *int64
	bridge           bool
	verifyTx         func(context.Context, pgx.Tx) error
}

type ProviderAttempt string

const (
	DirectAttempt  ProviderAttempt = EvidenceProviderDirect
	InquiryAttempt ProviderAttempt = EvidenceProviderInquiry
)

func (attempt ProviderAttempt) inquiryIncrement() int64 {
	if attempt == InquiryAttempt {
		return 1
	}
	return 0
}

func providerWrite(attempt ProviderAttempt) settlementWrite {
	return settlementWrite{evidenceSource: string(attempt), inquiryIncrement: attempt.inquiryIncrement()}
}

func alreadyCountedInquiryWrite() settlementWrite {
	return settlementWrite{evidenceSource: EvidenceProviderInquiry}
}

func (s settlement) persist(ctx context.Context, id string, res ChargeResult, write settlementWrite, job *river.Job[payenqueue.Args]) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PersistTimeout)
	defer cancel()
	write.bridge = s.bridge
	if job != nil {
		write.jobID = &job.ID
	}
	var decision Decision
	err := postgres.Transact(persistCtx, s.pool, func(tx pgx.Tx) error {
		if write.verifyTx != nil {
			if err := write.verifyTx(persistCtx, tx); err != nil {
				return err
			}
		}
		var err error
		decision, err = applyTx(persistCtx, tx, id, res, write, s.record)
		if err != nil {
			return err
		}
		if job != nil && decision.NewlyFinalized() {
			_, err = river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
		}
		return err
	})
	if err != nil {
		return err
	}
	if job == nil && decision.Kind == DecisionInsufficient {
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
