package mailtemplate

import (
	"errors"
	"fmt"
	htmltmpl "html/template"
	"io/fs"
	"strings"
	texttmpl "text/template"
	"unicode/utf8"

	"example.com/backend/internal/platform/runtime/strict"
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

type key struct {
	name    string
	version int64
}

type entry struct {
	subject *texttmpl.Template
	text    *texttmpl.Template
	html    *htmltmpl.Template
}

type Set struct {
	entries map[key]entry
}

func New() *Set {
	return &Set{entries: make(map[key]entry)}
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

func (s *Set) Add(name string, version int64, src Parts) error {
	switch {
	case s == nil:
		return fmt.Errorf("nil template set: %w", ErrInvalid)
	case name == "":
		return fmt.Errorf("template name: %w", ErrInvalid)
	case version < 1:
		return fmt.Errorf("template version: %w", ErrInvalid)
	}
	if s.entries == nil {
		s.entries = make(map[key]entry)
	}
	k := key{name: name, version: version}
	if _, exists := s.entries[k]; exists {
		return fmt.Errorf("duplicate template: %w", ErrInvalid)
	}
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
	s.entries[k] = entry{subject: subj, text: txt, html: htm}
	return nil
}

func (s *Set) AddFS(fsys fs.FS, name string, version int64, paths Files) error {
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
	return s.Add(name, version, Parts{Subject: string(subj), Text: string(txt), HTML: string(htm)})
}

func (s *Set) Render(name string, version int64, data any) (Rendered, error) {
	if s == nil || s.entries == nil {
		return Rendered{}, ErrUnknown
	}
	e, ok := s.entries[key{name: name, version: version}]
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
