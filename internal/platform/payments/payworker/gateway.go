package payworker

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

// ChargeStatus is the provider-reported outcome returned by a payment Gateway.
type ChargeStatus string

const (
	// StatusProcessing indicates the provider accepted the charge for asynchronous settlement.
	StatusProcessing ChargeStatus = ChargeStatus(paymentstate.StatusProcessing)
	// StatusSucceeded indicates the provider confirmed settlement.
	StatusSucceeded ChargeStatus = ChargeStatus(paymentstate.StatusSucceeded)
	// StatusDeclined indicates the provider or pre-send check declined the payment.
	StatusDeclined ChargeStatus = ChargeStatus(paymentstate.StatusDeclined)
	// StatusInsufficient indicates the provider response lacked conclusive proof.
	StatusInsufficient ChargeStatus = "insufficient"
	// StatusConflict indicates provider terms or charge identity conflicted with local state.
	StatusConflict ChargeStatus = "conflict"

	// EvidenceProviderDirect marks an outcome returned directly from an outbound charge call.
	EvidenceProviderDirect = "provider_direct"
	// EvidenceProviderInquiry marks an outcome confirmed via a provider status inquiry.
	EvidenceProviderInquiry = "provider_inquiry"
	// EvidenceOperatorVerified marks an outcome verified by an operator with provider charge proof.
	EvidenceOperatorVerified = "operator_verified"
	// EvidenceOperatorAsserted marks an operator-asserted decline without provider charge proof.
	EvidenceOperatorAsserted = "operator_asserted"
	// EvidencePreSendRejected marks a decline decided before any provider dispatch (e.g., expired or missing token).
	EvidencePreSendRejected = "pre_send_rejected"

	// MaxProviderNameBytes caps stored provider names.
	MaxProviderNameBytes = 64
	// MaxProviderChargeIDBytes caps stored provider charge identifiers.
	MaxProviderChargeIDBytes = 256
	// MaxDeclineCodeBytes caps stored decline reason codes.
	MaxDeclineCodeBytes = 64
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	// ErrRejected cancels or rejects malformed, missing, or invalid payment requests.
	ErrRejected reasonError = "payment_rejected"
	// ErrProviderAccess reports provider authentication or authorization failure.
	ErrProviderAccess reasonError = "payment_provider_access"
	// ErrUnconfirmed reports a missing or inconclusive provider status requiring retry or reconciliation.
	ErrUnconfirmed reasonError = "payment_unconfirmed"
	// ErrInvalidReply reports a conflicting or structurally invalid provider response.
	ErrInvalidReply reasonError = "payment_invalid_reply"
)

// ChargeRequest carries payment terms and token for Gateway.Charge. Its
// formatted and logged representations are redacted to protect PaymentToken.
type ChargeRequest struct {
	PaymentID     string
	ReservationID string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
}

func (r ChargeRequest) inquiry() Inquiry {
	return Inquiry{
		PaymentID:   r.PaymentID,
		AmountMinor: r.AmountMinor,
		Currency:    r.Currency,
	}
}

// String redacts ChargeRequest when formatted.
func (ChargeRequest) String() string { return "[redacted]" }

// GoString redacts ChargeRequest in %#v formatting.
func (ChargeRequest) GoString() string { return "payworker.ChargeRequest{[redacted]}" }

// LogValue redacts ChargeRequest in structured logs.
func (ChargeRequest) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// ChargeResult carries the provider status, charge proof, decline code, and
// optional polling delay returned by Gateway.Charge or Gateway.Status.
type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	// PollAfter overrides the default 30s snooze delay when Status is StatusProcessing.
	PollAfter time.Duration
}

func (r ChargeResult) hasProviderEvidence() bool {
	switch r.Status {
	case StatusProcessing, StatusSucceeded:
		return r.DeclineCode == "" && ValidProviderProof(r.ProviderName, r.ProviderChargeID)
	case StatusDeclined:
		return ValidProviderProof(r.ProviderName, r.ProviderChargeID) &&
			strict.CleanBounded(r.DeclineCode, MaxDeclineCodeBytes)
	case StatusConflict:
		return r.DeclineCode == "" && ValidProviderName(r.ProviderName) &&
			(r.ProviderChargeID == "" || strict.CleanBounded(r.ProviderChargeID, MaxProviderChargeIDBytes))
	default:
		return false
	}
}

// Inquiry carries the expected payment ID, amount, and currency verified by
// Gateway.Status during polling or reconciliation.
type Inquiry struct {
	PaymentID   string
	AmountMinor int64
	Currency    string
}

// Gateway abstracts outbound charge submission and authoritative status
// inquiry for a payment provider.
type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, expected Inquiry) (res ChargeResult, found bool, err error)
}

// ValidProviderName reports whether name is clean, within MaxProviderNameBytes,
// and free of spaces or '|'.
func ValidProviderName(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameBytes) && !strings.ContainsAny(name, " |")
}

// ValidProviderProof reports whether name and chargeID form a valid provider
// settlement proof.
func ValidProviderProof(name, chargeID string) bool {
	return ValidProviderName(name) && strict.CleanBounded(chargeID, MaxProviderChargeIDBytes)
}
