package payworker

import (
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/payments/paymentstate"
)

const defaultProcessingPollInterval = 30 * time.Second

// DecisionKind classifies how a payment state transition evaluated incoming
// provider or pre-send evidence.
type DecisionKind string

const (
	// DecisionApplied indicates the payment state advanced (to processing or a final outcome).
	DecisionApplied DecisionKind = "applied"
	// DecisionAlreadyApplied indicates an identical final outcome was already recorded.
	DecisionAlreadyApplied DecisionKind = "already_applied"
	// DecisionStale indicates the evidence was superseded by an existing final outcome or dispatch state.
	DecisionStale DecisionKind = "stale"
	// DecisionInsufficient indicates provider evidence was incomplete or unconfirmed.
	DecisionInsufficient DecisionKind = "insufficient"
	// DecisionConflict indicates contradictory provider evidence; a dispute row was recorded.
	DecisionConflict DecisionKind = "conflict"
	// DecisionBlocked indicates an existing dispute blocks further automated transitions.
	DecisionBlocked DecisionKind = "blocked"
)

// Decision holds the outcome of applying provider evidence to a locked payment
// row, including the outcome EventID (when finalized) and polling schedule.
type Decision struct {
	Kind               DecisionKind
	EventID            string
	insufficientReason reasonError
	pollAfter          time.Duration
	pollUntil          time.Time
}

type lockedPayment struct {
	dispatchSnapshot
	provider    string
	chargeID    string
	declineCode string
	eventID     string
	disputed    bool
}

func (p lockedPayment) isFinalized() bool {
	return p.eventID != ""
}

func (p lockedPayment) sameCharge(res ChargeResult) bool {
	return p.provider == res.ProviderName && p.chargeID == res.ProviderChargeID
}

func (p lockedPayment) decide(res ChargeResult, source string) DecisionKind {
	if p.disputed {
		return DecisionBlocked
	}
	if source == EvidencePreSendRejected {
		return p.decidePreSend()
	}
	if !res.hasProviderEvidence() {
		if p.isFinalized() {
			return DecisionStale
		}
		return DecisionInsufficient
	}
	if res.Status == StatusConflict {
		return DecisionConflict
	}
	if p.isFinalized() {
		return p.decideFinalized(res)
	}
	return p.decideOpen(res)
}

func (p lockedPayment) decidePreSend() DecisionKind {
	if !p.beforeFirstDispatch() || p.underReview || p.isFinalized() {
		return DecisionStale
	}
	return DecisionApplied
}

func (p lockedPayment) decideOpen(res ChargeResult) DecisionKind {
	if p.status == paymentstate.StatusProcessing && !p.sameCharge(res) {
		return DecisionConflict
	}
	return DecisionApplied
}

func (p lockedPayment) decideFinalized(res ChargeResult) DecisionKind {
	if !p.sameCharge(res) {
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

// JobResult translates decision into the River worker return value: cancels on
// conflict/blocked, snoozes for processing status polls up to pollUntil,
// returns the insufficient reason on retryable failure, and nil otherwise.
func (decision Decision) JobResult() error {
	switch decision.Kind {
	case DecisionConflict, DecisionBlocked:
		return river.JobCancel(ErrInvalidReply)
	case DecisionInsufficient:
		return decision.insufficientReason
	case DecisionApplied:
		remaining := time.Until(decision.pollUntil)
		if remaining <= 0 {
			return nil
		}
		delay := decision.pollAfter
		if delay <= 0 {
			delay = defaultProcessingPollInterval
		}
		return river.JobSnooze(min(delay, remaining))
	default:
		return nil
	}
}

func (decision Decision) reconcileJobResult() error {
	if decision.Kind == DecisionInsufficient {
		return river.JobCancel(decision.insufficientReason)
	}
	return decision.JobResult()
}

func insufficientReason(res ChargeResult) reasonError {
	if res.Status == StatusInsufficient {
		return ErrUnconfirmed
	}
	return ErrInvalidReply
}
