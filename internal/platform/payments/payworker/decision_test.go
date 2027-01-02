package payworker

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/payments/paymentstate"
)

func TestChargeResultHasProviderEvidence(t *testing.T) {
	t.Parallel()
	maxProvider := strings.Repeat("a", MaxProviderNameBytes)
	maxCharge := strings.Repeat("c", MaxProviderChargeIDBytes)
	maxDecline := strings.Repeat("d", MaxDeclineCodeBytes)
	for _, tc := range []struct {
		name string
		res  ChargeResult
		want bool
	}{
		{
			name: "processing_valid",
			res:  ChargeResult{Status: StatusProcessing, ProviderName: maxProvider, ProviderChargeID: maxCharge},
			want: true,
		},
		{
			name: "processing_with_decline_code",
			res:  ChargeResult{Status: StatusProcessing, ProviderName: "stub", ProviderChargeID: "ch_1", DeclineCode: "declined"},
			want: false,
		},
		{
			name: "processing_missing_charge_id",
			res:  ChargeResult{Status: StatusProcessing, ProviderName: "stub"},
			want: false,
		},
		{
			name: "succeeded_valid",
			res:  ChargeResult{Status: StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ch_1"},
			want: true,
		},
		{
			name: "succeeded_with_decline_code",
			res:  ChargeResult{Status: StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ch_1", DeclineCode: "declined"},
			want: false,
		},
		{
			name: "succeeded_bad_provider_space",
			res:  ChargeResult{Status: StatusSucceeded, ProviderName: "bad name", ProviderChargeID: "ch_1"},
			want: false,
		},
		{
			name: "succeeded_bad_provider_pipe",
			res:  ChargeResult{Status: StatusSucceeded, ProviderName: "a|b", ProviderChargeID: "ch_1"},
			want: false,
		},
		{
			name: "succeeded_provider_too_long",
			res:  ChargeResult{Status: StatusSucceeded, ProviderName: maxProvider + "x", ProviderChargeID: "ch_1"},
			want: false,
		},
		{
			name: "succeeded_charge_too_long",
			res:  ChargeResult{Status: StatusSucceeded, ProviderName: "stub", ProviderChargeID: maxCharge + "x"},
			want: false,
		},
		{
			name: "declined_valid",
			res:  ChargeResult{Status: StatusDeclined, ProviderName: "stub", ProviderChargeID: "ch_1", DeclineCode: maxDecline},
			want: true,
		},
		{
			name: "declined_missing_code",
			res:  ChargeResult{Status: StatusDeclined, ProviderName: "stub", ProviderChargeID: "ch_1"},
			want: false,
		},
		{
			name: "declined_code_too_long",
			res:  ChargeResult{Status: StatusDeclined, ProviderName: "stub", ProviderChargeID: "ch_1", DeclineCode: maxDecline + "x"},
			want: false,
		},
		{
			name: "declined_missing_charge_id",
			res:  ChargeResult{Status: StatusDeclined, ProviderName: "stub", DeclineCode: "expired"},
			want: false,
		},
		{
			name: "conflict_without_charge_id",
			res:  ChargeResult{Status: StatusConflict, ProviderName: "stub"},
			want: true,
		},
		{
			name: "conflict_with_charge_id",
			res:  ChargeResult{Status: StatusConflict, ProviderName: "stub", ProviderChargeID: "ch_1"},
			want: true,
		},
		{
			name: "conflict_with_decline_code",
			res:  ChargeResult{Status: StatusConflict, ProviderName: "stub", DeclineCode: "declined"},
			want: false,
		},
		{
			name: "conflict_missing_provider",
			res:  ChargeResult{Status: StatusConflict},
			want: false,
		},
		{
			name: "conflict_bad_charge_id",
			res:  ChargeResult{Status: StatusConflict, ProviderName: "stub", ProviderChargeID: "bad\nid"},
			want: false,
		},
		{
			name: "insufficient",
			res:  ChargeResult{Status: StatusInsufficient, ProviderName: "stub", ProviderChargeID: "ch_1"},
			want: false,
		},
		{
			name: "unknown_status",
			res:  ChargeResult{Status: "unknown", ProviderName: "stub", ProviderChargeID: "ch_1"},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.res.hasProviderEvidence(); got != tc.want {
				t.Fatalf("hasProviderEvidence(%+v) = %t, want %t", tc.res, got, tc.want)
			}
		})
	}
}

func TestLockedPaymentDecide(t *testing.T) {
	t.Parallel()
	const eventID = "019a0000-0000-7000-8000-000000000001"
	processing := ChargeResult{Status: StatusProcessing, ProviderName: "stub", ProviderChargeID: "ch_1"}
	succeeded := ChargeResult{Status: StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ch_1"}
	declined := ChargeResult{Status: StatusDeclined, ProviderName: "stub", ProviderChargeID: "ch_1", DeclineCode: "insufficient_funds"}
	declinedOtherCode := ChargeResult{Status: StatusDeclined, ProviderName: "stub", ProviderChargeID: "ch_1", DeclineCode: "expired_card"}
	otherCharge := ChargeResult{Status: StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ch_2"}
	otherProvider := ChargeResult{Status: StatusSucceeded, ProviderName: "other", ProviderChargeID: "ch_1"}
	conflict := ChargeResult{Status: StatusConflict, ProviderName: "stub"}
	insufficient := ChargeResult{Status: StatusInsufficient}
	preSend := ChargeResult{Status: StatusDeclined, DeclineCode: "expired_before_dispatch"}

	pending := lockedPayment{status: paymentstate.StatusPending}
	uncertain := lockedPayment{status: paymentstate.StatusUncertain, dispatchCount: 1}
	openProcessing := lockedPayment{
		status:        paymentstate.StatusProcessing,
		dispatchCount: 1,
		provider:      "stub",
		chargeID:      "ch_1",
	}
	finalSucceeded := lockedPayment{
		status:        paymentstate.StatusSucceeded,
		dispatchCount: 1,
		provider:      "stub",
		chargeID:      "ch_1",
		eventID:       eventID,
	}
	finalDeclined := lockedPayment{
		status:        paymentstate.StatusDeclined,
		dispatchCount: 1,
		provider:      "stub",
		chargeID:      "ch_1",
		declineCode:   "insufficient_funds",
		eventID:       eventID,
	}

	for _, tc := range []struct {
		name    string
		payment lockedPayment
		res     ChargeResult
		source  string
		want    DecisionKind
	}{
		{
			name:    "disputed_open_blocks_provider_result",
			payment: lockedPayment{dispatchSnapshot: uncertain.dispatchSnapshot, disputed: true},
			res:     succeeded,
			source:  EvidenceProviderInquiry,
			want:    DecisionBlocked,
		},
		{
			name:    "disputed_finalized_blocks_matching_result",
			payment: lockedPayment{dispatchSnapshot: finalSucceeded.dispatchSnapshot, provider: "stub", chargeID: "ch_1", eventID: eventID, disputed: true},
			res:     succeeded,
			source:  EvidenceProviderInquiry,
			want:    DecisionBlocked,
		},
		{
			name:    "disputed_pending_blocks_pre_send_rejection",
			payment: lockedPayment{dispatchSnapshot: pending.dispatchSnapshot, disputed: true},
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionBlocked,
		},
		{
			name:    "pre_send_applies_to_fresh_pending",
			payment: pending,
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionApplied,
		},
		{
			name:    "pre_send_stale_after_dispatch",
			payment: uncertain,
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionStale,
		},
		{
			name:    "pre_send_stale_when_uncertain_without_dispatch_count",
			payment: lockedPayment{status: paymentstate.StatusUncertain},
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionStale,
		},
		{
			name:    "pre_send_stale_when_pending_has_dispatch_count",
			payment: lockedPayment{status: paymentstate.StatusPending, dispatchCount: 1},
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionStale,
		},
		{
			name:    "pre_send_stale_when_under_review",
			payment: lockedPayment{status: paymentstate.StatusPending, underReview: true},
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionStale,
		},
		{
			name:    "pre_send_stale_when_finalized",
			payment: lockedPayment{dispatchSnapshot: pending.dispatchSnapshot, eventID: eventID},
			res:     preSend,
			source:  EvidencePreSendRejected,
			want:    DecisionStale,
		},
		{
			name:    "insufficient_on_open_payment",
			payment: uncertain,
			res:     insufficient,
			source:  EvidenceProviderInquiry,
			want:    DecisionInsufficient,
		},
		{
			name:    "insufficient_on_finalized_payment_is_stale",
			payment: finalSucceeded,
			res:     insufficient,
			source:  EvidenceProviderInquiry,
			want:    DecisionStale,
		},
		{
			name:    "conflict_status_on_open_payment",
			payment: uncertain,
			res:     conflict,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "conflict_status_on_finalized_payment",
			payment: finalSucceeded,
			res:     conflict,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "open_uncertain_applies_processing",
			payment: uncertain,
			res:     processing,
			source:  EvidenceProviderDirect,
			want:    DecisionApplied,
		},
		{
			name:    "open_uncertain_applies_succeeded",
			payment: uncertain,
			res:     succeeded,
			source:  EvidenceProviderDirect,
			want:    DecisionApplied,
		},
		{
			name:    "open_processing_same_charge_continues_processing",
			payment: openProcessing,
			res:     processing,
			source:  EvidenceProviderInquiry,
			want:    DecisionApplied,
		},
		{
			name:    "open_processing_same_charge_finalizes",
			payment: openProcessing,
			res:     succeeded,
			source:  EvidenceProviderInquiry,
			want:    DecisionApplied,
		},
		{
			name:    "open_processing_different_charge_conflicts",
			payment: openProcessing,
			res:     otherCharge,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "open_processing_different_provider_conflicts",
			payment: openProcessing,
			res:     otherProvider,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "finalized_succeeded_same_outcome_already_applied",
			payment: finalSucceeded,
			res:     succeeded,
			source:  EvidenceProviderInquiry,
			want:    DecisionAlreadyApplied,
		},
		{
			name:    "finalized_declined_same_code_already_applied",
			payment: finalDeclined,
			res:     declined,
			source:  EvidenceProviderInquiry,
			want:    DecisionAlreadyApplied,
		},
		{
			name:    "finalized_same_charge_processing_is_stale",
			payment: finalSucceeded,
			res:     processing,
			source:  EvidenceProviderInquiry,
			want:    DecisionStale,
		},
		{
			name:    "finalized_different_charge_processing_conflicts",
			payment: finalDeclined,
			res:     ChargeResult{Status: StatusProcessing, ProviderName: "stub", ProviderChargeID: "ch_other"},
			source:  EvidenceProviderDirect,
			want:    DecisionConflict,
		},
		{
			name:    "finalized_different_charge_succeeded_conflicts",
			payment: finalSucceeded,
			res:     otherCharge,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "finalized_different_provider_conflicts",
			payment: finalSucceeded,
			res:     otherProvider,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "finalized_changed_outcome_conflicts",
			payment: finalSucceeded,
			res:     declined,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
		{
			name:    "finalized_changed_decline_code_conflicts",
			payment: finalDeclined,
			res:     declinedOtherCode,
			source:  EvidenceProviderInquiry,
			want:    DecisionConflict,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.payment.decide(tc.res, tc.source); got != tc.want {
				t.Fatalf("decide() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDecisionJobResults(t *testing.T) {
	t.Parallel()
	for _, kind := range []DecisionKind{DecisionConflict, DecisionBlocked} {
		d := Decision{Kind: kind}
		for name, err := range map[string]error{"job": d.JobResult(), "reconcile": d.reconcileJobResult()} {
			if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, ErrInvalidReply) {
				t.Errorf("%s %s = %v, want JobCancel(ErrInvalidReply)", kind, name, err)
			}
		}
	}

	for _, reason := range []reasonError{ErrUnconfirmed, ErrInvalidReply} {
		d := Decision{Kind: DecisionInsufficient, insufficientReason: reason}
		if err := d.JobResult(); !errors.Is(err, reason) {
			t.Errorf("JobResult(insufficient %s) = %v, want %v", reason, err, reason)
		} else if _, canceled := errors.AsType[*river.JobCancelError](err); canceled {
			t.Errorf("JobResult(insufficient %s) unexpectedly canceled job", reason)
		}
		if cancelErr, ok := errors.AsType[*river.JobCancelError](d.reconcileJobResult()); !ok || !errors.Is(cancelErr, reason) {
			t.Errorf("reconcileJobResult(insufficient %s) = %v, want JobCancel(%v)", reason, cancelErr, reason)
		}
	}

	for _, d := range []Decision{
		{},
		{Kind: DecisionAlreadyApplied},
		{Kind: DecisionStale},
		{Kind: DecisionApplied},
		{Kind: DecisionApplied, pollUntil: time.Now().Add(-time.Second)},
	} {
		if err := d.JobResult(); err != nil {
			t.Errorf("JobResult(%+v) = %v, want nil", d, err)
		}
		if err := d.reconcileJobResult(); err != nil {
			t.Errorf("reconcileJobResult(%+v) = %v, want nil", d, err)
		}
	}

	for _, tc := range []struct {
		name      string
		pollAfter time.Duration
		remaining time.Duration
		want      time.Duration
	}{
		{"default_interval", 0, 5 * time.Minute, 30 * time.Second},
		{"negative_interval_uses_default", -time.Second, 5 * time.Minute, 30 * time.Second},
		{"custom_interval", 45 * time.Second, 5 * time.Minute, 45 * time.Second},
		{"clamped_to_remaining", 45 * time.Second, 10 * time.Second, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				d := Decision{
					Kind:      DecisionApplied,
					pollAfter: tc.pollAfter,
					pollUntil: time.Now().Add(tc.remaining),
				}
				err := d.JobResult()
				snooze, ok := errors.AsType[*river.JobSnoozeError](err)
				if !ok {
					t.Fatalf("JobResult() = %v, want JobSnoozeError", err)
				}
				if snooze.Duration != tc.want {
					t.Fatalf("snooze duration = %v, want %v", snooze.Duration, tc.want)
				}
			})
		})
	}

	if got := insufficientReason(ChargeResult{Status: StatusInsufficient}); got != ErrUnconfirmed {
		t.Fatalf("insufficientReason(StatusInsufficient) = %v, want ErrUnconfirmed", got)
	}
	if got := insufficientReason(ChargeResult{Status: StatusSucceeded}); got != ErrInvalidReply {
		t.Fatalf("insufficientReason(StatusSucceeded) = %v, want ErrInvalidReply", got)
	}
}
