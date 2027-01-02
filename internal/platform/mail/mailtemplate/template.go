// Package mailtemplate manages versioned email subject, plain-text, and HTML
// templates with strict missing-key checking and output normalization bounds.
package mailtemplate

import (
	"errors"
	"fmt"
	htmltmpl "html/template"
	"io/fs"
	"strings"
	texttmpl "text/template"
	"unicode/utf8"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// MaxSubjectBytes caps normalized email subject length.
	MaxSubjectBytes = 256
	// MaxBodyBytes caps combined normalized Text and HTML body byte length (256 KiB).
	MaxBodyBytes = 256 << 10
)

var (
	// ErrUnknown indicates the requested mail.TemplateRef is not registered in Set.
	ErrUnknown = errors.New("mail_template_unknown")
	// ErrInvalid indicates invalid template registration, execution failure, or out-of-bounds rendered output.
	ErrInvalid = errors.New("mail_template_invalid")
)

// Parts holds raw template sources for an email's subject, plain-text, and HTML parts.
type Parts struct {
	Subject string
	Text    string
	HTML    string
}

// Files holds filesystem paths to the subject, plain-text, and HTML template files.
type Files struct {
	Subject string
	Text    string
	HTML    string
}

// Rendered holds normalized subject, plain-text, and HTML email content.
type Rendered struct {
	Subject string
	Text    string
	HTML    string
}

type entry struct {
	subject *texttmpl.Template
	text    *texttmpl.Template
	html    *htmltmpl.Template
}

// Set holds parsed, versioned email templates keyed by mail.TemplateRef.
// Populate Set at startup via Add or AddFS; once populated, Render is safe for
// concurrent use.
type Set struct {
	entries map[mail.TemplateRef]entry
}

// Add parses and registers src under ref using missingkey=error (text/template
// for Subject and Text, html/template for HTML). Invalid or duplicate refs and
// template syntax errors wrap ErrInvalid.
func (s *Set) Add(ref mail.TemplateRef, src Parts) error {
	if err := s.validateRegistration(ref); err != nil {
		return err
	}
	subject, err := texttmpl.New(ref.Name + ".subject").Option("missingkey=error").Parse(src.Subject)
	if err != nil {
		return fmt.Errorf("parse subject: %w: %w", err, ErrInvalid)
	}
	text, err := texttmpl.New(ref.Name + ".text").Option("missingkey=error").Parse(src.Text)
	if err != nil {
		return fmt.Errorf("parse text: %w: %w", err, ErrInvalid)
	}
	html, err := htmltmpl.New(ref.Name + ".html").Option("missingkey=error").Parse(src.HTML)
	if err != nil {
		return fmt.Errorf("parse html: %w: %w", err, ErrInvalid)
	}
	if s.entries == nil {
		s.entries = make(map[mail.TemplateRef]entry)
	}
	s.entries[ref] = entry{subject: subject, text: text, html: html}
	return nil
}

// AddFS reads template files at paths from fsys and registers them under ref.
func (s *Set) AddFS(fsys fs.FS, ref mail.TemplateRef, paths Files) error {
	if err := s.validateRegistration(ref); err != nil {
		return err
	}
	if fsys == nil {
		return fmt.Errorf("nil filesystem: %w", ErrInvalid)
	}
	subject, err := fs.ReadFile(fsys, paths.Subject)
	if err != nil {
		return err
	}
	text, err := fs.ReadFile(fsys, paths.Text)
	if err != nil {
		return err
	}
	html, err := fs.ReadFile(fsys, paths.HTML)
	if err != nil {
		return err
	}
	return s.Add(ref, Parts{Subject: string(subject), Text: string(text), HTML: string(html)})
}

func (s *Set) validateRegistration(ref mail.TemplateRef) error {
	if s == nil {
		return fmt.Errorf("nil template set: %w", ErrInvalid)
	}
	if err := ref.Validate(); err != nil {
		return fmt.Errorf("%w: %w", err, ErrInvalid)
	}
	if _, exists := s.entries[ref]; exists {
		return fmt.Errorf("duplicate template: %w", ErrInvalid)
	}
	return nil
}

// Render executes the templates registered under ref with data and normalizes
// the output. Unknown refs return ErrUnknown; missing keys, execution errors,
// or invalid/oversized output wrap ErrInvalid.
func (s *Set) Render(ref mail.TemplateRef, data any) (Rendered, error) {
	if s == nil {
		return Rendered{}, ErrUnknown
	}
	e, ok := s.entries[ref]
	if !ok {
		return Rendered{}, ErrUnknown
	}
	var subject, text, html strings.Builder
	if err := e.subject.Execute(&subject, data); err != nil {
		return Rendered{}, fmt.Errorf("render subject: %w", ErrInvalid)
	}
	if err := e.text.Execute(&text, data); err != nil {
		return Rendered{}, fmt.Errorf("render text: %w", ErrInvalid)
	}
	if err := e.html.Execute(&html, data); err != nil {
		return Rendered{}, fmt.Errorf("render html: %w", ErrInvalid)
	}
	return Rendered{
		Subject: subject.String(),
		Text:    text.String(),
		HTML:    html.String(),
	}.Normalize()
}

// Normalize trims surrounding whitespace and enforces clean single-line Subject
// within MaxSubjectBytes, non-empty valid UTF-8 Text and HTML, and combined
// body size within MaxBodyBytes.
func (r Rendered) Normalize() (Rendered, error) {
	r.Subject = strings.TrimSpace(r.Subject)
	r.Text = strings.TrimSpace(r.Text)
	r.HTML = strings.TrimSpace(r.HTML)
	switch {
	case !strict.CleanBounded(r.Subject, MaxSubjectBytes):
		return Rendered{}, fmt.Errorf("subject: %w", ErrInvalid)
	case r.Text == "" || !utf8.ValidString(r.Text):
		return Rendered{}, fmt.Errorf("text: %w", ErrInvalid)
	case r.HTML == "" || !utf8.ValidString(r.HTML):
		return Rendered{}, fmt.Errorf("html: %w", ErrInvalid)
	case len(r.Text)+len(r.HTML) > MaxBodyBytes:
		return Rendered{}, fmt.Errorf("body size: %w", ErrInvalid)
	}
	return r, nil
}
