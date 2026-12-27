package budget

import (
	"math"
	"time"

	"example.com/backend/internal/platform/service/configerr"
)

var (
	errWrite           = configerr.New("write")
	ErrTimeoutConflict = errWrite.Field("TimeoutMillis", configerr.Conflict)
)

type Write struct {
	Timeout              time.Duration
	AcquireTimeout       time.Duration
	SlowAcquireThreshold time.Duration
	CommitReserve        time.Duration
	MinimumRequest       time.Duration
}

func DefaultWrite() Write {
	return Write{
		Timeout:              1350 * time.Millisecond,
		AcquireTimeout:       50 * time.Millisecond,
		SlowAcquireThreshold: 10 * time.Millisecond,
		CommitReserve:        550 * time.Millisecond,
	}
}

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

func (b Write) Reserve() time.Duration {
	if b.Validate() != nil {
		return math.MaxInt64
	}
	return b.reserve()
}

func (b Write) reserve() time.Duration {
	return max(b.CommitReserve+CallerReserve, b.MinimumRequest)
}

func (b Write) FullReserve() time.Duration {
	if b.Validate() != nil {
		return math.MaxInt64
	}
	return b.Timeout + CallerReserve
}

func (b Write) ValidateTimeout(ms int64) error {
	return b.validateTimeout(ms, 0)
}

func (b Write) ValidatePortalTimeout(ms int64) error {
	return b.validateTimeout(ms, CallerReserve)
}

func (b Write) validateTimeout(ms int64, extra time.Duration) error {
	if err := b.Validate(); err != nil {
		return err
	}
	if ms <= 0 || ms > math.MaxInt64/int64(time.Millisecond) || time.Duration(ms)*time.Millisecond-extra <= b.reserve() {
		return ErrTimeoutConflict
	}
	return nil
}
