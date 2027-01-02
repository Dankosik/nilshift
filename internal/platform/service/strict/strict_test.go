package strict_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/strict"
)

func TestParseAndValidUUID(t *testing.T) {
	t.Parallel()
	const valid = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	id, ok := strict.ParseUUID(valid)
	if !ok || id.String() != valid || !strict.ValidUUID(valid) {
		t.Fatalf("ParseUUID(%q) = (%v, %v), want canonical match", valid, id, ok)
	}
	for _, bad := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		strings.ToUpper(valid),
		strings.ReplaceAll(valid, "-", ""),
		"{" + valid + "}",
		"urn:uuid:" + valid,
		" " + valid,
		valid + " ",
		"not-a-uuid",
	} {
		if _, ok := strict.ParseUUID(bad); ok || strict.ValidUUID(bad) {
			t.Errorf("accepted invalid UUID %q", bad)
		}
	}
}

func TestCleanHelpers(t *testing.T) {
	t.Parallel()
	if !strict.CleanText("hello world") || !strict.CleanText("") {
		t.Fatal("CleanText rejected valid text")
	}
	for _, bad := range []string{"bad\x00text", "bad\ntext", "bad\rtext", "bad\ttext", string([]byte{0xff})} {
		if strict.CleanText(bad) || strict.CleanBounded(bad, 64) {
			t.Errorf("accepted control or invalid UTF-8 string %q", bad)
		}
	}
	if !strict.CleanBounded("ok", 2) || strict.CleanBounded("too", 2) || strict.CleanBounded("", 2) || strict.CleanBounded(" ok", 4) || strict.CleanBounded("ok ", 4) {
		t.Fatal("CleanBounded boundary checks failed")
	}
	if !strict.CleanTrimmed("hello world") || strict.CleanTrimmed("") || strict.CleanTrimmed(" hi") || strict.CleanTrimmed("hi ") || strict.CleanTrimmed("\u00a0hi") {
		t.Fatal("CleanTrimmed boundary checks failed")
	}
	if !strict.CleanToken("token-1_2") || !strict.CleanToken("a") {
		t.Fatal("CleanToken rejected valid token")
	}
	for _, bad := range []string{"", " ", "a b", "a\tb", "a\u00a0b", "a\nb", "a\x00b", string([]byte{0xff})} {
		if strict.CleanToken(bad) {
			t.Errorf("CleanToken accepted %q", bad)
		}
	}
}

func TestValidBareEmail(t *testing.T) {
	t.Parallel()
	if !strict.ValidBareEmail("alice@example.test") {
		t.Fatal("ValidBareEmail rejected valid address")
	}
	for _, bad := range []string{
		"",
		" alice@example.test",
		"alice@example.test ",
		"\u00a0alice@example.test",
		"al\u0085ice@example.test",
		"Alice <alice@example.test>",
		"<alice@example.test>",
		"\"a\tb\"@example.test",
		"\"a\nb\"@example.test",
		"not-an-email",
	} {
		if strict.ValidBareEmail(bad) {
			t.Errorf("ValidBareEmail accepted %q", bad)
		}
	}
}

func TestEqualFoldASCII(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"", "", true},
		{"MaxWorkers", "maxworkers", true},
		{"MAXWORKERS", "maxworkers", true},
		{"a-z_09", "A-Z_09", true},
		{"\u017f", "\u017f", true},
		{"\u017f", "s", false},
		{"\u017f", "S", false},
		{"MaxByte\u017f", "MaxBytes", false},
		{"\u212a", "k", false},
		{"\u212a", "K", false},
		{"MaxWor\u212aers", "MaxWorkers", false},
		{"@", "`", false},
		{"[", "{", false},
		{"abc", "abcd", false},
	} {
		if got := strict.EqualFoldASCII(tc.a, tc.b); got != tc.want {
			t.Errorf("EqualFoldASCII(%q, %q) = %t, want %t", tc.a, tc.b, got, tc.want)
		}
		if got := strict.EqualFoldASCII(tc.b, tc.a); got != tc.want {
			t.Errorf("EqualFoldASCII(%q, %q) = %t, want %t", tc.b, tc.a, got, tc.want)
		}
	}
}
