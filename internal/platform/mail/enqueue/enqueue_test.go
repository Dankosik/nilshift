package mailenqueue

import (
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
)

func TestSpecValidation(t *testing.T) {
	valid := Spec{
		DeliveryKey: "invitation:019ff8c0-7248-795e-8260-53bec31e66a1",
		SourceKind:  "invitation",
		SourceID:    "019ff8c0-7248-795e-8260-53bec31e66a1",
		Template:    mail.TemplateRef{Name: "invitation", Version: 1},
		SendBy:      time.Now().UTC().Add(time.Hour),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	if (Args{}).Kind() != Kind {
		t.Fatalf("unexpected kind %q", (Args{}).Kind())
	}
	bad := []struct {
		name   string
		field  string
		mutate func(*Spec)
	}{
		{name: "empty_delivery_key", field: "DeliveryKey", mutate: func(s *Spec) { s.DeliveryKey = "" }},
		{name: "delivery_key_too_long", field: "DeliveryKey", mutate: func(s *Spec) { s.DeliveryKey = strings.Repeat("a", 257) }},
		{name: "delivery_key_control_char", field: "DeliveryKey", mutate: func(s *Spec) { s.DeliveryKey = "bad\nkey" }},
		{name: "empty_source_kind", field: "SourceKind", mutate: func(s *Spec) { s.SourceKind = "" }},
		{name: "blank_source_kind", field: "SourceKind", mutate: func(s *Spec) { s.SourceKind = " " }},
		{name: "padded_delivery_key", field: "DeliveryKey", mutate: func(s *Spec) { s.DeliveryKey += " " }},
		{name: "nil_source_id", field: "SourceID", mutate: func(s *Spec) { s.SourceID = "00000000-0000-0000-0000-000000000000" }},
		{name: "uppercase_source_id", field: "SourceID", mutate: func(s *Spec) { s.SourceID = strings.ToUpper(valid.SourceID) }},
		{name: "invalid_template_name", field: "TemplateName", mutate: func(s *Spec) { s.Template.Name = "Bad Name" }},
		{name: "zero_template_version", field: "TemplateVersion", mutate: func(s *Spec) { s.Template.Version = 0 }},
		{name: "zero_send_by", field: "SendBy", mutate: func(s *Spec) { s.SendBy = time.Time{} }},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			if err := s.Validate(); !errors.Is(err, ErrInvalid) || err.Error() != tc.field+": mail_spec_invalid" {
				t.Fatalf("got %v, want ErrInvalid identifying only %s", err, tc.field)
			}
		})
	}
	if created, err := RecordTx(t.Context(), nil, nil, valid); created || !errors.Is(err, ErrInvalid) ||
		!strings.Contains(err.Error(), "transaction or River client") {
		t.Fatalf("nil handles returned (%t, %v), want (false, ErrInvalid)", created, err)
	}
}
