package mailtemplate

import (
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail"
)

func TestTemplateRenderingAndSafety(t *testing.T) {
	set := New()
	first := mail.TemplateRef{Name: "invite", Version: 1}
	second := mail.TemplateRef{Name: "invite", Version: 2}
	if err := set.Add(mail.TemplateRef{Name: "Bad Name", Version: 1}, Parts{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("registered a name rejected at enqueue: %v", err)
	}
	fsys := fstest.MapFS{
		"invite.v1.subject.txt": {Data: []byte("Invitation {{.Room}}\n")},
		"invite.v1.txt":         {Data: []byte("Room: {{.Room}} ({{.ID}})")},
		"invite.v1.html":        {Data: []byte("<p>Room: {{.Room}} ({{.ID}})</p>")},
	}
	if err := set.AddFS(fsys, first, Files{
		Subject: "invite.v1.subject.txt",
		Text:    "invite.v1.txt",
		HTML:    "invite.v1.html",
	}); err != nil {
		t.Fatal(err)
	}
	if err := set.Add(first, Parts{Subject: "dup", Text: "dup", HTML: "dup"}); !errors.Is(err, ErrInvalid) ||
		err.Error() != "duplicate template: mail_template_invalid" {
		t.Fatalf("duplicate registration returned %v, want ErrInvalid", err)
	}
	if err := set.Add(second, Parts{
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
	if _, err := set.Render(mail.TemplateRef{Name: "invite", Version: 3}, nil); !errors.Is(err, ErrUnknown) {
		t.Fatalf("unknown version returned %v, want ErrUnknown", err)
	}
	if _, err := set.Render(first, map[string]string{"Room": "R1"}); !errors.Is(err, ErrInvalid) ||
		err.Error() != "render text: mail_template_invalid" {
		t.Fatalf("missing key returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render(first, map[string]string{"Room": "Bad\r\nBcc: evil@example.test", "ID": "abc"}); !errors.Is(err, ErrInvalid) ||
		err.Error() != "subject: mail_template_invalid" {
		t.Fatalf("CRLF subject returned %v, want ErrInvalid", err)
	}
	if _, err := set.Render(second, map[string]string{"Room": "hall\x1bB"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("control in subject returned %v, want ErrInvalid", err)
	}
}

func TestInvalidBodyPart(t *testing.T) {
	for _, invalid := range []string{" \n", "\xff"} {
		for _, tc := range []struct {
			part string
			body Rendered
		}{
			{"text", Rendered{Subject: "Hello", Text: invalid, HTML: "<p>Hello</p>"}},
			{"html", Rendered{Subject: "Hello", Text: "Hello", HTML: invalid}},
		} {
			if _, err := tc.body.Normalize(); !errors.Is(err, ErrInvalid) || err.Error() != tc.part+": mail_template_invalid" {
				t.Errorf("invalid %s returned %v", tc.part, err)
			}
		}
	}
}

func TestCombinedBodyLimit(t *testing.T) {
	body := Rendered{Subject: "Welcome", Text: "a", HTML: strings.Repeat("b", MaxBodyBytes-1)}
	if _, err := body.Normalize(); err != nil {
		t.Fatal(err)
	}
	body.Text += "a"
	if _, err := body.Normalize(); !errors.Is(err, ErrInvalid) || err.Error() != "body size: mail_template_invalid" {
		t.Fatalf("oversized body returned %v, want body size error", err)
	}
}

func TestRenderErrorsIdentifyOnlyTheFailedPart(t *testing.T) {
	for _, tc := range []struct {
		part string
		src  Parts
	}{
		{"subject", Parts{Subject: "{{.Private}}", Text: "Hello", HTML: "<p>Hello</p>"}},
		{"html", Parts{Subject: "Hello", Text: "Hello", HTML: "{{.Private}}"}},
	} {
		set := New()
		ref := mail.TemplateRef{Name: "private-name", Version: 1}
		if err := set.Add(ref, tc.src); err != nil {
			t.Fatal(err)
		}
		if _, err := set.Render(ref, map[string]string{}); !errors.Is(err, ErrInvalid) ||
			err.Error() != "render "+tc.part+": mail_template_invalid" {
			t.Fatalf("render %s returned %v", tc.part, err)
		}
	}
}
