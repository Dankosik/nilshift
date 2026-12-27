package contract

import "example.com/backend/internal/platform/event"

const Stream = "PAYMENTS"

var Outcome = event.Subject("payments.outcome.v1")
