package title

import (
	"strings"
	"unicode/utf8"
)

func Valid(s string) bool {
	return s != "" && len(s) <= 512 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
