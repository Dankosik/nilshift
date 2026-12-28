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
	name := ref.Name
	subj, err := texttmpl.New(name + ".subject").Option("missingkey=error").Parse(src.Subject)
	if err != nil {
		return err
	}
	txt, err := texttmpl.New(name + ".text").Option("missingkey=error").Parse(src.Text)
	if err != nil {
		return err
	}
	htm, err := htmltmpl.New(name + ".html").Option("missingkey=error").Parse(src.HTML)
	if err != nil {
		return err
	}
	s.entries[ref] = entry{subject: subj, text: txt, html: htm}
	return nil
}

func (s *Set) AddFS(fsys fs.FS, ref mail.TemplateRef, paths Files) error {
	if fsys == nil {
		return fmt.Errorf("nil filesystem: %w", ErrInvalid)
	}
	subj, err := fs.ReadFile(fsys, paths.Subject)
	if err != nil {
		return err
	}
	txt, err := fs.ReadFile(fsys, paths.Text)
	if err != nil {
		return err
	}
	htm, err := fs.ReadFile(fsys, paths.HTML)
	if err != nil {
		return err
	}
	return s.Add(ref, Parts{Subject: string(subj), Text: string(txt), HTML: string(htm)})
}

func (s *Set) Render(ref mail.TemplateRef, data any) (Rendered, error) {
	if s == nil || s.entries == nil {
		return Rendered{}, ErrUnknown
	}
	e, ok := s.entries[ref]
	if !ok {
		return Rendered{}, ErrUnknown
	}
	var subjBuf, textBuf, htmlBuf strings.Builder
	if err := e.subject.Execute(&subjBuf, data); err != nil {
		return Rendered{}, fmt.Errorf("render subject: %w", ErrInvalid)
	}
	if err := e.text.Execute(&textBuf, data); err != nil {
		return Rendered{}, fmt.Errorf("render text: %w", ErrInvalid)
	}
	if err := e.html.Execute(&htmlBuf, data); err != nil {
		return Rendered{}, fmt.Errorf("render html: %w", ErrInvalid)
	}
	return Rendered{
		Subject: subjBuf.String(),
		Text:    textBuf.String(),
		HTML:    htmlBuf.String(),
	}.Normalize()
}

func (r Rendered) Normalize() (Rendered, error) {
	subject := strings.TrimSpace(r.Subject)
	text := strings.TrimSpace(r.Text)
	html := strings.TrimSpace(r.HTML)
	switch {
	case !strict.CleanBounded(subject, MaxSubjectBytes):
		return Rendered{}, fmt.Errorf("subject: %w", ErrInvalid)
	case text == "" || !utf8.ValidString(text):
		return Rendered{}, fmt.Errorf("text: %w", ErrInvalid)
	case html == "" || !utf8.ValidString(html):
		return Rendered{}, fmt.Errorf("html: %w", ErrInvalid)
	case len(text)+len(html) > MaxBodyBytes:
		return Rendered{}, fmt.Errorf("body size: %w", ErrInvalid)
	}
	return Rendered{Subject: subject, Text: text, HTML: html}, nil
}
