// Package strict provides Layer 1 canonical string, UUID, email, and ASCII
// equality predicates used at external trust boundaries.
package strict

import (
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"
	"uuid"
)

// CanonicalUUIDLen is the exact byte length of a canonical hyphenated UUID string.
const CanonicalUUIDLen = 36

// ParseUUID parses a canonical 36-byte lowercase hyphenated non-nil UUID,
// rejecting uppercase hex digits (A-F) and the all-zero nil UUID.
func ParseUUID(raw string) (uuid.UUID, bool) {
	if len(raw) != CanonicalUUIDLen {
		return uuid.Nil(), false
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() || strings.ContainsAny(raw, "ABCDEF") {
		return uuid.Nil(), false
	}
	return id, true
}

// ValidUUID reports whether raw is accepted by ParseUUID.
func ValidUUID(raw string) bool {
	_, ok := ParseUUID(raw)
	return ok
}

// CleanText reports whether s is valid UTF-8 containing no Unicode control
// characters. The empty string is accepted.
func CleanText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

// CleanToken reports whether s is non-empty CleanText containing no Unicode
// whitespace.
func CleanToken(s string) bool {
	return s != "" && CleanText(s) && !strings.ContainsFunc(s, unicode.IsSpace)
}

// CleanTrimmed reports whether s is non-empty CleanText without leading or
// trailing whitespace.
func CleanTrimmed(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && CleanText(s)
}

// CleanBounded reports whether s satisfies CleanTrimmed and len(s) <= maxLen
// in bytes.
func CleanBounded(s string, maxLen int) bool {
	return len(s) <= maxLen && CleanTrimmed(s)
}

// ValidBareEmail reports whether addr is CleanTrimmed and parses as a bare
// RFC 5322 address with no display name and exact canonical round-trip match.
func ValidBareEmail(addr string) bool {
	if !CleanTrimmed(addr) {
		return false
	}
	parsed, err := mail.ParseAddress(addr)
	return err == nil && parsed.Name == "" && parsed.Address == addr
}

// EqualFoldASCII reports whether a and b are equal under ASCII-only case
// folding (A-Z mapped to a-z), without full Unicode case folding.
func EqualFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}
