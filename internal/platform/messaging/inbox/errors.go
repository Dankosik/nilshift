package inbox

import (
	"errors"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	// ErrInvalid aliases event.ErrInvalid for malformed envelopes or payloads.
	ErrInvalid = event.ErrInvalid
	// ErrIncompatible aliases event.ErrUnsupported for unexpected event subjects.
	ErrIncompatible = event.ErrUnsupported
	// ErrConflict indicates an event ID was already recorded with a different
	// subject, entity, or payload digest, or failed post-condition verification.
	ErrConflict = errors.New("inbox identity conflict")

	// ErrUncertain indicates a commit outcome could not be confirmed (wrapping
	// postgres.ErrCommitUnknown) or downstream verification was inconclusive;
	// callers must not ACK or Term.
	ErrUncertain = errors.New("inbox commit uncertain")
	// ErrQuarantined indicates the delivery failed permanently or exhausted
	// retries and was durably recorded in app.inbox_quarantine.
	ErrQuarantined = errors.New("inbox quarantine committed")

	// ErrQuarantineMismatch indicates an existing quarantine row at the same
	// stream coordinates holds a different subject or payload.
	ErrQuarantineMismatch = errors.New("inconsistent delivery at quarantine coordinates")
	// ErrReceiptExists indicates CaptureMissing found an existing matching
	// receipt in app.inbox.
	ErrReceiptExists = errors.New("inbox receipt already exists")
	// ErrQuarantineNotFound indicates no app.inbox_quarantine row matches quarantineID.
	ErrQuarantineNotFound = errors.New("inbox quarantine row not found")
	// ErrQuarantineClosed indicates the quarantine row is no longer in the
	// investigating state.
	ErrQuarantineClosed = errors.New("inbox quarantine row already closed")

	// ErrConfig categorizes invalid inbox consumer or generation configuration.
	ErrConfig = configerr.New("inbox")
	// ErrAccess indicates missing PostgreSQL privileges, nil database handles, or
	// read-only database state.
	ErrAccess = errors.New("inbox_access_failed")

	// ErrPull indicates opening the JetStream pull iterator failed.
	ErrPull = errors.New("inbox pull failed")
	// ErrFetch indicates fetching the next message from JetStream failed.
	ErrFetch = errors.New("inbox fetch failed")
	// ErrMetadataMismatch indicates a delivered JetStream message lacked valid or
	// matching stream/consumer metadata.
	ErrMetadataMismatch = errors.New("inbox metadata mismatch")

	errInvalidReason       = errors.New("invalid quarantine reason")
	errForgedQuarantine    = errors.New("handler cannot confirm quarantine")
	errDeliveryInterrupted = errors.New("inbox delivery interrupted")
)
