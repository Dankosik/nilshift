package budget

import (
	"math"
	"time"

	"example.com/backend/internal/platform/service/configerr"
)

var (
	errWrite = configerr.New("write")
	// ErrTimeoutConflict is returned by Write.ValidateTimeout when a request
	// timeout does not leave enough room above the write reserve.
	ErrTimeoutConflict = errWrite.Field("TimeoutMillis", configerr.Conflict)
)

// Write defines the timeout, connection-acquire, and commit-reserve bounds for
// a durable write workflow. The zero value fails Validate; start from
// DefaultWrite.
type Write struct {
	// Timeout is the maximum total duration for a write attempt; must exceed
	// CommitReserve and not overflow when adding CallerReserve.
	Timeout time.Duration
	// AcquireTimeout is the maximum wait for a connection or pool slot; must be
	// positive.
	AcquireTimeout time.Duration
	// SlowAcquireThreshold is the acquire duration above which acquisition is
	// reported as slow; must be positive.
	SlowAcquireThreshold time.Duration
	// CommitReserve is the time kept in reserve for committing after work
	// completes; must be positive and strictly less than Timeout.
	CommitReserve time.Duration
	// MinimumRequest is an optional floor on the required remaining request
	// deadline; must be non-negative (zero disables the extra floor).
	MinimumRequest time.Duration
}

// DefaultWrite returns the platform default write budget (1350 ms timeout,
// 50 ms acquire timeout, 10 ms slow acquire threshold, 550 ms commit reserve).
func DefaultWrite() Write {
	return Write{
		Timeout:              1350 * time.Millisecond,
		AcquireTimeout:       50 * time.Millisecond,
		SlowAcquireThreshold: 10 * time.Millisecond,
		CommitReserve:        550 * time.Millisecond,
	}
}

// Validate checks that all durations in b are in range and that Timeout exceeds
// CommitReserve. Returned errors wrap configerr.ErrInvalid.
func (b Write) Validate() error {
	switch {
	case b.AcquireTimeout <= 0:
		return errWrite.Field("AcquireTimeout", configerr.OutOfRange)
	case b.SlowAcquireThreshold <= 0:
		return errWrite.Field("SlowAcquireThreshold", configerr.OutOfRange)
	case b.CommitReserve <= 0:
		return errWrite.Field("CommitReserve", configerr.OutOfRange)
	case b.Timeout <= b.CommitReserve || b.Timeout > math.MaxInt64-CallerReserve:
		return errWrite.Field("Timeout", configerr.OutOfRange)
	case b.MinimumRequest < 0:
		return errWrite.Field("MinimumRequest", configerr.OutOfRange)
	}
	return nil
}

// Reserve returns the minimum remaining request deadline needed to attempt a
// write (max(CommitReserve+CallerReserve, MinimumRequest)). It fails closed
// by returning math.MaxInt64 when b is invalid.
func (b Write) Reserve() time.Duration {
	if b.Validate() != nil {
		return math.MaxInt64
	}
	return b.reserve()
}

func (b Write) reserve() time.Duration {
	return max(b.CommitReserve+CallerReserve, b.MinimumRequest)
}

// FullReserve returns the full request deadline envelope for a write plus
// caller reply reserve (max(MinimumRequest, Timeout+CallerReserve)). It fails
// closed by returning math.MaxInt64 when b is invalid.
func (b Write) FullReserve() time.Duration {
	if b.Validate() != nil {
		return math.MaxInt64
	}
	return max(b.MinimumRequest, b.Timeout+CallerReserve)
}

// ValidateTimeout verifies that b is valid and that ms milliseconds is
// positive, representable as time.Duration, and strictly greater than
// b.Reserve(), returning ErrTimeoutConflict otherwise.
func (b Write) ValidateTimeout(ms int64) error {
	if err := b.Validate(); err != nil {
		return err
	}
	if ms <= 0 || ms > math.MaxInt64/int64(time.Millisecond) || time.Duration(ms)*time.Millisecond <= b.reserve() {
		return ErrTimeoutConflict
	}
	return nil
}
