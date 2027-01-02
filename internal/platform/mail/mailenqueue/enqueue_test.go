package mailenqueue_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailenqueue"
)

type stubTx struct{ pgx.Tx }

func TestSpecValidation(t *testing.T) {
	valid := mailenqueue.Spec{
		DeliveryKey: "invitation:019ff8c0-7248-795e-8260-53bec31e66a1",
		SourceKind:  "invitation",
		SourceID:    "019ff8c0-7248-795e-8260-53bec31e66a1",
		Template:    mail.TemplateRef{Name: "invitation", Version: 1},
		SendBy:      time.Now().UTC().Add(time.Hour),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	atBounds := valid
	atBounds.DeliveryKey = strings.Repeat("k", 256)
	atBounds.SourceKind = strings.Repeat("s", 64)
	if err := atBounds.Validate(); err != nil {
		t.Fatalf("spec at exact bounds rejected: %v", err)
	}
	var args mailenqueue.Args
	if args.Kind() != mailenqueue.Kind || args.InsertOpts().Queue != mailenqueue.Queue {
		t.Fatalf("unexpected routing: kind=%q queue=%q", args.Kind(), args.InsertOpts().Queue)
	}
	bad := []struct {
		name   string
		field  string
		mutate func(*mailenqueue.Spec)
	}{
		{name: "empty_delivery_key", field: "DeliveryKey", mutate: func(s *mailenqueue.Spec) { s.DeliveryKey = "" }},
		{name: "delivery_key_too_long", field: "DeliveryKey", mutate: func(s *mailenqueue.Spec) { s.DeliveryKey = strings.Repeat("a", 257) }},
		{name: "delivery_key_control_char", field: "DeliveryKey", mutate: func(s *mailenqueue.Spec) { s.DeliveryKey = "bad\nkey" }},
		{name: "empty_source_kind", field: "SourceKind", mutate: func(s *mailenqueue.Spec) { s.SourceKind = "" }},
		{name: "source_kind_too_long", field: "SourceKind", mutate: func(s *mailenqueue.Spec) { s.SourceKind = strings.Repeat("s", 65) }},
		{name: "blank_source_kind", field: "SourceKind", mutate: func(s *mailenqueue.Spec) { s.SourceKind = " " }},
		{name: "padded_delivery_key", field: "DeliveryKey", mutate: func(s *mailenqueue.Spec) { s.DeliveryKey += " " }},
		{name: "nil_source_id", field: "SourceID", mutate: func(s *mailenqueue.Spec) { s.SourceID = "00000000-0000-0000-0000-000000000000" }},
		{name: "uppercase_source_id", field: "SourceID", mutate: func(s *mailenqueue.Spec) { s.SourceID = strings.ToUpper(valid.SourceID) }},
		{name: "invalid_template_name", field: "TemplateName", mutate: func(s *mailenqueue.Spec) { s.Template.Name = "Bad Name" }},
		{name: "zero_template_version", field: "TemplateVersion", mutate: func(s *mailenqueue.Spec) { s.Template.Version = 0 }},
		{name: "zero_send_by", field: "SendBy", mutate: func(s *mailenqueue.Spec) { s.SendBy = time.Time{} }},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			if err := s.Validate(); !errors.Is(err, mailenqueue.ErrInvalid) || err.Error() != tc.field+": mail_spec_invalid" {
				t.Fatalf("got %v, want ErrInvalid identifying only %s", err, tc.field)
			}
		})
	}
	inserter, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	if err := mailenqueue.RecordTx(t.Context(), nil, inserter, valid); !errors.Is(err, mailenqueue.ErrInvalid) ||
		!strings.Contains(err.Error(), "transaction or River client") {
		t.Fatalf("nil tx returned %v, want ErrInvalid", err)
	}
	if err := mailenqueue.RecordTx(t.Context(), stubTx{}, nil, valid); !errors.Is(err, mailenqueue.ErrInvalid) ||
		!strings.Contains(err.Error(), "transaction or River client") {
		t.Fatalf("nil client returned %v, want ErrInvalid", err)
	}
	if err := mailenqueue.RecordTx(t.Context(), stubTx{}, inserter, mailenqueue.Spec{}); !errors.Is(err, mailenqueue.ErrInvalid) {
		t.Fatalf("invalid spec returned %v, want ErrInvalid", err)
	}
}
