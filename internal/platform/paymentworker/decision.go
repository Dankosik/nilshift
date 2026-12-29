package payworker

import (
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/paymentstate"
)

const defaultProcessingPollInterval = 30 * time.Second

type DecisionKind string

const (
	decisionReady          DecisionKind = "ready"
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
