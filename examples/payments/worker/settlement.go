package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/internal/platform/postgres"
)

const (
	persistTimeout                = 1500 * time.Millisecond
	defaultProcessingPollInterval = 30 * time.Second
)

type settlement struct {
	pool        *pgxpool.Pool
	onSettledTx OnSettledTx
	status      func(context.Context, string) (ChargeResult, bool, error)
	callTimeout time.Duration
	bridge      bool
}

func (w *Worker) settlement() settlement {
	return settlement{
		pool: w.Pool, onSettledTx: w.OnSettledTx, bridge: w.bridge,
		status: w.Gateway.Status, callTimeout: cmp.Or(w.CallTimeout, defaultCallTimeout),
	}
}

func (s settlement) inquire(ctx context.Context, paymentID string) (ChargeResult, bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, s.callTimeout)
	defer cancel()
	return s.status(callCtx, paymentID)
}

type settlementWrite struct {
	evidenceSource   string
	inquiryIncrement int64
	jobID            *int64
	preSendSnapshot  dispatchSnapshot
	bridge           bool
}

func (s settlement) persist(ctx context.Context, id string, res ChargeResult, write settlementWrite, job *river.Job[payenqueue.Args]) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	write.bridge = s.bridge
	if job != nil {
		write.jobID = &job.ID
	}
	var decision Decision
	err := postgres.Transact(persistCtx, s.pool, func(tx pgx.Tx) error {
		var err error
		decision, err = applyTx(persistCtx, tx, id, res, write, s.onSettledTx)
		if err != nil {
			return err
		}
		if job != nil && decision.Kind == DecisionApplied && decision.EventID != "" {
			_, err = river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
		}
		return err
	})
	if err != nil {
		return err
	}
	if job == nil && decision.Kind == DecisionInsufficient {
		return river.JobCancel(insufficientReason(res))
	}
	return decision.JobResult(res)
}

func (decision Decision) JobResult(res ChargeResult) error {
	switch decision.Kind {
	case DecisionConflict, DecisionBlocked:
		return river.JobCancel(ErrInvalidReply)
	case DecisionInsufficient:
		return insufficientReason(res)
	default:
		if remaining := time.Until(decision.pollUntil); remaining > 0 {
			delay := res.PollAfter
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
