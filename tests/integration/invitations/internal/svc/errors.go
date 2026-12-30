package svc

import (
	"errors"
	"fmt"
)

var (
	ErrForbidden             = errors.New("access denied")
	ErrInvalidEmail          = errors.New("invalid invitation email")
	ErrResendLimited         = errors.New("invitation resend rate exceeded")
	ErrNotFound              = errors.New("invitation not found")
	ErrInvalidReply          = errors.New("invalid dependency reply")
	ErrDependencyUnavailable = errors.New("dependency unavailable")
	ErrDependencyTimeout     = errors.New("dependency timed out")
	ErrReplayDenied          = fmt.Errorf("invitation replay: %w", ErrForbidden)
	ErrSourceTimeout         = fmt.Errorf("permission source: %w", ErrDependencyTimeout)
	ErrSourceUnavailable     = fmt.Errorf("permission source: %w", ErrDependencyUnavailable)
)
