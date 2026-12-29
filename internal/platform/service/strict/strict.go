package strict

import (
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"
	"uuid"
)

const CanonicalUUIDLen = 36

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

func ValidUUID(raw string) bool {
	_, ok := ParseUUID(raw)
	return ok
}

func CleanText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

func CleanToken(s string) bool {
	return s != "" && CleanText(s) && !strings.ContainsFunc(s, unicode.IsSpace)
}

func CleanTrimmed(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && CleanText(s)
}

func CleanBounded(s string, maxLen int) bool {
	return len(s) <= maxLen && CleanTrimmed(s)
}

func ValidBareEmail(addr string) bool {
	if !CleanTrimmed(addr) {
		return false
	}
	parsed, err := mail.ParseAddress(addr)
	return err == nil && parsed.Name == "" && parsed.Address == addr
}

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
