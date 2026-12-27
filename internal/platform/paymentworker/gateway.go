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
	StatusNotAccepted  ChargeStatus = "not_accepted"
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

func (ChargeRequest) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	PollAfter        time.Duration
	Redispatch       RedispatchProof
}

type RedispatchProof struct {
	PaymentID            string
	PriorSendersExcluded bool
	DeduplicatedUntil    time.Time
}

func (res ChargeResult) redispatchUntil(paymentID string) (time.Time, bool) {
	p := res.Redispatch
	if res != (ChargeResult{Status: StatusNotAccepted, Redispatch: p}) ||
		p.PaymentID != paymentID || !p.PriorSendersExcluded || p.DeduplicatedUntil.IsZero() {
		return time.Time{}, false
	}
	return p.DeduplicatedUntil, true
}

type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, paymentID string) (res ChargeResult, found bool, err error)
}

func ValidProviderName(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameBytes) && !strings.ContainsAny(name, " |")
}

func ValidProviderProof(name, chargeID string) bool {
	return ValidProviderName(name) && strict.CleanBounded(chargeID, MaxProviderChargeIDBytes)
}
