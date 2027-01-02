package mailworker

import "example.com/backend/internal/platform/mail/internal/reason"

const (
	// ErrRenderFailed records a permanent template rendering or validation failure.
	ErrRenderFailed = reason.ErrRenderFailed
	// ErrRecipientMissing records that no deliverable recipient address exists for the source record.
	ErrRecipientMissing = reason.ErrRecipientMissing
	// ErrSourceUnavailable records a retryable failure loading email content from the source.
	ErrSourceUnavailable = reason.ErrSourceUnavailable
)
