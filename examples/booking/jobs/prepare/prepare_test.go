package prepare

import (
	"context"
	"errors"
	"strings"
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestSourceAccessPreservesFailures(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	if err := CheckSourceAccess(t.Context(), pool); err == nil || errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("closed source pool returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := CheckSourceAccess(ctx, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled source check returned %v", err)
	}
}

func TestBookingConfirmationTemplateV1(t *testing.T) {
	rendered, err := templates.Render(mail.TemplateRef{Name: "booking_confirmation", Version: 1}, bookingTemplateData{
		ReservationID: "044bd3a3-4f66-4776-868f-258e951ef287", Office: "west", Room: "R<script>1</script>",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rendered.Subject != "Booking confirmed: west / R<script>1</script>" {
		t.Fatalf("unexpected subject %q", rendered.Subject)
	}
	if strings.Contains(rendered.HTML, "<script>") || !strings.Contains(rendered.HTML, "&lt;script&gt;") {
		t.Fatalf("HTML was not escaped: %q", rendered.HTML)
	}
	if !strings.Contains(rendered.Text, "Room: R<script>1</script>") {
		t.Fatalf("unexpected text body: %q", rendered.Text)
	}
}
