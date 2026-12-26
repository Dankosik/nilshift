package prepare

import (
	"context"
	"errors"
	"strings"
	"testing"

	"example.com/backend/internal/platform/jobs"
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

func TestInvitationTemplateV1(t *testing.T) {
	rendered, err := RenderInvitation(1, "044bd3a3-4f66-4776-868f-258e951ef287")
	if err != nil {
		t.Fatal(err)
	}
	if rendered.Subject != "You are invited to join the team" {
		t.Fatalf("unexpected subject %q", rendered.Subject)
	}
	if !strings.Contains(rendered.Text, "044bd3a3-4f66-4776-868f-258e951ef287") ||
		!strings.Contains(rendered.HTML, "<code>044bd3a3-4f66-4776-868f-258e951ef287</code>") {
		t.Fatalf("unexpected rendered bodies: text=%q html=%q", rendered.Text, rendered.HTML)
	}
	escaped, err := RenderInvitation(1, "<script>alert(1)</script>")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(escaped.HTML, "<script>") || !strings.Contains(escaped.HTML, "&lt;script&gt;") {
		t.Fatalf("HTML was not escaped: %q", escaped.HTML)
	}
}
