package payworker

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

type ChargeStatus string

const (
	StatusProcessing   ChargeStatus = ChargeStatus(paymentstate.StatusProcessing)
	StatusSucceeded    ChargeStatus = ChargeStatus(paymentstate.StatusSucceeded)
	StatusDeclined     ChargeStatus = ChargeStatus(paymentstate.StatusDeclined)
	StatusInsufficient ChargeStatus = "insufficient"
	StatusConflict     ChargeStatus = "conflict"

	MaxProviderNameBytes     = 64
	MaxProviderChargeIDBytes = 256
	MaxDeclineCodeBytes      = 64
)

type ChargeRequest struct {
	PaymentID     string
	ReservationID string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
}

func (ChargeRequest) String() string       { return "[redacted]" }
func (ChargeRequest) GoString() string     { return "payworker.ChargeRequest{[redacted]}" }
func (ChargeRequest) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	PollAfter        time.Duration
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

type Inquiry struct {
	PaymentID   string
	AmountMinor int64
	Currency    string
}

type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, expected Inquiry) (res ChargeResult, found bool, err error)
}

func ValidProviderName(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameBytes) && !strings.ContainsAny(name, " |")
}

func ValidProviderProof(name, chargeID string) bool {
	return ValidProviderName(name) && strict.CleanBounded(chargeID, MaxProviderChargeIDBytes)
}
