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
	MaxSubjectBytes = 256
	MaxBodyBytes    = 256 << 10
)

var (
	ErrUnknown = errors.New("mail_template_unknown")
	ErrInvalid = errors.New("mail_template_invalid")
)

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

type Set struct {
	entries map[mail.TemplateRef]entry
}

func New() *Set {
	return &Set{entries: make(map[mail.TemplateRef]entry)}
}

type Parts struct {
	Subject string
	Text    string
	HTML    string
}

type Files struct {
	Subject string
	Text    string
	HTML    string
}

func (s *Set) Add(ref mail.TemplateRef, src Parts) error {
	if s == nil {
		return fmt.Errorf("nil template set: %w", ErrInvalid)
	}
	if err := ref.Validate(); err != nil {
		return fmt.Errorf("%w: %w", err, ErrInvalid)
	}
	if s.entries == nil {
		s.entries = make(map[mail.TemplateRef]entry)
	}
	if _, exists := s.entries[ref]; exists {
		return fmt.Errorf("duplicate template: %w", ErrInvalid)
	}
	subject, err := texttmpl.New(ref.Name + ".subject").Option("missingkey=error").Parse(src.Subject)
	if err != nil {
		return err
	}
	text, err := texttmpl.New(ref.Name + ".text").Option("missingkey=error").Parse(src.Text)
	if err != nil {
		return err
	}
	html, err := htmltmpl.New(ref.Name + ".html").Option("missingkey=error").Parse(src.HTML)
	if err != nil {
		return err
	}
	s.entries[ref] = entry{subject: subject, text: text, html: html}
	return nil
}

func (s *Set) AddFS(fsys fs.FS, ref mail.TemplateRef, paths Files) error {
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
