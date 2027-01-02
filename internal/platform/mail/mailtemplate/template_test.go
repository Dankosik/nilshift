package mailtemplate_test

import (
	"errors"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailtemplate"
)

func TestTemplateRenderingAndSafety(t *testing.T) {
	var set mailtemplate.Set
	first := mail.TemplateRef{Name: "invite", Version: 1}
	second := mail.TemplateRef{Name: "invite", Version: 2}
	if err := set.Add(mail.TemplateRef{Name: "Bad Name", Version: 1}, mailtemplate.Parts{}); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("registered a name rejected at enqueue: %v", err)
	}
	fsys := fstest.MapFS{
		"invite.v1.subject.txt": {Data: []byte("Invitation {{.Room}}\n")},
		"invite.v1.txt":         {Data: []byte("Room: {{.Room}} ({{.ID}})")},
		"invite.v1.html":        {Data: []byte("<p>Room: {{.Room}} ({{.ID}})</p>")},
	}
	if err := set.AddFS(fsys, first, mailtemplate.Files{
		Subject: "invite.v1.subject.txt",
		Text:    "invite.v1.txt",
		HTML:    "invite.v1.html",
	}); err != nil {
		t.Fatal(err)
	}
	if err := set.Add(first, mailtemplate.Parts{Subject: "dup", Text: "dup", HTML: "dup"}); !errors.Is(err, mailtemplate.ErrInvalid) ||
		err.Error() != "duplicate template: mail_template_invalid" {
		t.Fatalf("duplicate registration returned %v, want ErrInvalid", err)
	}
	if err := set.Add(second, mailtemplate.Parts{
		Subject: "V2 {{.Room}}",
		Text:    "V2 {{.Room}}",
		HTML:    "<p>V2 {{.Room}}</p>",
	}); err != nil {
		t.Fatal(err)
	}
	out, err := set.Render(first, map[string]string{
		"Room": `<script>alert("x")</script>`,
		"ID":   "abc",
	})
	if err != nil {
		t.Fatalf("render failed: %v", err)
	}
	if strings.Contains(out.HTML, "<script>") || !strings.Contains(out.HTML, "&lt;script&gt;") {
		t.Fatalf("HTML was not escaped: %q", out.HTML)
	}
	if !strings.Contains(out.Text, `<script>alert("x")</script>`) {
		t.Fatalf("unexpected plain text: %q", out.Text)
	}
	v2, err := set.Render(second, map[string]string{"Room": "R1"})
	if err != nil || v2.Subject != "V2 R1" {
		t.Fatalf("v2 render got %+v, %v", v2, err)
	}
	if _, err := set.Render(mail.TemplateRef{Name: "invite", Version: 3}, nil); !errors.Is(err, mailtemplate.ErrUnknown) {
		t.Fatalf("unknown version returned %v, want ErrUnknown", err)
	}
	if _, err := set.Render(first, map[string]string{"Room": "R1"}); !errors.Is(err, mailtemplate.ErrInvalid) ||
		err.Error() != "render text: mail_template_invalid" {
		t.Fatalf("missing key returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render(first, map[string]string{"Room": "Bad\r\nBcc: evil@example.test", "ID": "abc"}); !errors.Is(err, mailtemplate.ErrInvalid) ||
		err.Error() != "subject: mail_template_invalid" {
		t.Fatalf("CRLF subject returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render(second, map[string]string{"Room": "hall\x1bB"}); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("control in subject returned %v, want ErrInvalid", err)
	}
}

func TestRegistrationValidationAndParseErrors(t *testing.T) {
	ref := mail.TemplateRef{Name: "invite", Version: 1}
	validParts := mailtemplate.Parts{Subject: "Hi", Text: "Hello", HTML: "<p>Hello</p>"}
	files := mailtemplate.Files{Subject: "missing.subject", Text: "missing.txt", HTML: "missing.html"}

	var nilSet *mailtemplate.Set
	if err := nilSet.Add(ref, validParts); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("nil Set.Add = %v, want ErrInvalid", err)
	}
	if err := nilSet.AddFS(fstest.MapFS{}, ref, files); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("nil Set.AddFS = %v, want ErrInvalid", err)
	}
	if _, err := nilSet.Render(ref, nil); !errors.Is(err, mailtemplate.ErrUnknown) {
		t.Fatalf("nil Set.Render = %v, want ErrUnknown", err)
	}

	var set mailtemplate.Set
	if err := set.AddFS(nil, ref, files); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("AddFS(nil) = %v, want ErrInvalid", err)
	}
	if err := set.AddFS(fstest.MapFS{}, mail.TemplateRef{Name: "Bad", Version: 1}, files); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("AddFS(invalid ref) = %v, want ErrInvalid before reading files", err)
	}
	if err := set.AddFS(fstest.MapFS{}, ref, files); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("AddFS(missing files) = %v, want fs.ErrNotExist", err)
	}
	if err := set.Add(ref, validParts); err != nil {
		t.Fatal(err)
	}
	if err := set.AddFS(fstest.MapFS{}, ref, files); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("AddFS(duplicate ref) = %v, want ErrInvalid before reading files", err)
	}

	for _, tc := range []struct {
		part  string
		parts mailtemplate.Parts
	}{
		{part: "subject", parts: mailtemplate.Parts{Subject: "{{", Text: "Hello", HTML: "<p>Hello</p>"}},
		{part: "text", parts: mailtemplate.Parts{Subject: "Hi", Text: "{{", HTML: "<p>Hello</p>"}},
		{part: "html", parts: mailtemplate.Parts{Subject: "Hi", Text: "Hello", HTML: "<p>{{</p>"}},
	} {
		t.Run(tc.part+"_syntax", func(t *testing.T) {
			var s mailtemplate.Set
			err := s.Add(ref, tc.parts)
			if !errors.Is(err, mailtemplate.ErrInvalid) || !strings.HasPrefix(err.Error(), "parse "+tc.part+": ") ||
				err.Error() == "parse "+tc.part+": "+mailtemplate.ErrInvalid.Error() {
				t.Fatalf("Add(%s syntax) = %v, want wrapped parse %s error + ErrInvalid", tc.part, err, tc.part)
			}
			if _, err := s.Render(ref, nil); !errors.Is(err, mailtemplate.ErrUnknown) {
				t.Fatalf("failed Add(%s) left template registered: %v", tc.part, err)
			}
		})
	}
}

func TestInvalidBodyPart(t *testing.T) {
	for _, invalid := range []string{" \n", "\xff"} {
		for _, tc := range []struct {
			part string
			body mailtemplate.Rendered
		}{
			{"text", mailtemplate.Rendered{Subject: "Hello", Text: invalid, HTML: "<p>Hello</p>"}},
			{"html", mailtemplate.Rendered{Subject: "Hello", Text: "Hello", HTML: invalid}},
		} {
			if _, err := tc.body.Normalize(); !errors.Is(err, mailtemplate.ErrInvalid) || err.Error() != tc.part+": mail_template_invalid" {
				t.Errorf("invalid %s returned %v", tc.part, err)
			}
		}
	}
}

func TestSubjectAndCombinedBodyLimits(t *testing.T) {
	atSubjectLimit := mailtemplate.Rendered{
		Subject: "  " + strings.Repeat("s", mailtemplate.MaxSubjectBytes) + "\n",
		Text:    "  Hello  ",
		HTML:    "\n<p>Hello</p>\n",
	}
	normalized, err := atSubjectLimit.Normalize()
	if err != nil {
		t.Fatalf("subject at limit rejected: %v", err)
	}
	if len(normalized.Subject) != mailtemplate.MaxSubjectBytes || normalized.Text != "Hello" || normalized.HTML != "<p>Hello</p>" {
		t.Fatalf("unexpected normalized output: %+v", normalized)
	}
	overSubjectLimit := mailtemplate.Rendered{
		Subject: strings.Repeat("s", mailtemplate.MaxSubjectBytes+1),
		Text:    "Hello",
		HTML:    "<p>Hello</p>",
	}
	if _, err := overSubjectLimit.Normalize(); !errors.Is(err, mailtemplate.ErrInvalid) || err.Error() != "subject: mail_template_invalid" {
		t.Fatalf("oversized subject returned %v, want subject error", err)
	}

	body := mailtemplate.Rendered{Subject: "Welcome", Text: "a", HTML: strings.Repeat("b", mailtemplate.MaxBodyBytes-1)}
	if _, err := body.Normalize(); err != nil {
		t.Fatal(err)
	}
	body.Text += "a"
	if _, err := body.Normalize(); !errors.Is(err, mailtemplate.ErrInvalid) || err.Error() != "body size: mail_template_invalid" {
		t.Fatalf("oversized body returned %v, want body size error", err)
	}
}

func TestRenderErrorsIdentifyOnlyTheFailedPart(t *testing.T) {
	for _, tc := range []struct {
		part string
		src  mailtemplate.Parts
	}{
		{"subject", mailtemplate.Parts{Subject: "{{.Private}}", Text: "Hello", HTML: "<p>Hello</p>"}},
		{"html", mailtemplate.Parts{Subject: "Hello", Text: "Hello", HTML: "{{.Private}}"}},
	} {
		var set mailtemplate.Set
		ref := mail.TemplateRef{Name: "private-name", Version: 1}
		if err := set.Add(ref, tc.src); err != nil {
			t.Fatal(err)
		}
		if _, err := set.Render(ref, map[string]string{}); !errors.Is(err, mailtemplate.ErrInvalid) ||
			err.Error() != "render "+tc.part+": mail_template_invalid" {
			t.Fatalf("render %s returned %v", tc.part, err)
		}
	}
}
