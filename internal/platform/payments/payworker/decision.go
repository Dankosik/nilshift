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
	decisionReady DecisionKind = "ready"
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

func (p lockedPayment) decide(res ChargeResult, source string) DecisionKind {
	if p.disputed {
		return DecisionBlocked
	}
	hasOutcome := p.eventID != ""
	if source == EvidencePreSendRejected {
		if !p.beforeFirstDispatch() || p.underReview || hasOutcome {
			return DecisionStale
		}
		return decisionReady
	}
	if !res.hasProviderEvidence() {
		if hasOutcome {
			return DecisionStale
		}
		return DecisionInsufficient
	}
	sameCharge := p.provider == res.ProviderName && p.chargeID == res.ProviderChargeID
	switch {
	case res.Status == StatusConflict:
		return DecisionConflict
	case !sameCharge && (hasOutcome || p.status == paymentstate.StatusProcessing):
		return DecisionConflict
	case !hasOutcome:
		return decisionReady
	case res.Status == StatusProcessing:
		return DecisionStale
	case p.status == paymentstate.Status(res.Status) && p.declineCode == res.DeclineCode:
		return DecisionAlreadyApplied
	default:
		return DecisionConflict
	}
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

func insufficientReason(res ChargeResult) reasonError {
	if res.Status == StatusInsufficient {
		return ErrUnconfirmed
	}
	return ErrInvalidReply
}
