package catalog

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"example.org/museum/internal/platform/service/strict"
)

var language = regexp.MustCompile("^[a-z]{2}$")

func ValidTarget(id, locale string) bool { return strict.ValidUUID(id) && language.MatchString(locale) }
func ValidTitle(title string) bool {
	return strings.TrimSpace(title) != "" && strict.CleanText(title) && utf8.RuneCountInString(title) <= 160
}
