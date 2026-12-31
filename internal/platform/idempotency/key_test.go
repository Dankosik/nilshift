package idempotency

import (
	"strings"
	"testing"
)

func TestScopeValidForReceipt(t *testing.T) {
	s := Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	if !s.ValidForReceipt() {
		t.Fatal("canonical receipt scope rejected")
	}
	s.Key = "office-7/change-12"
	if s.ValidForReceipt() || s.Ref() == "" {
		t.Fatal("history key must support correlation without qualifying for standard receipts")
	}
}

func TestScopeRef(t *testing.T) {
	base := Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	ref := base.Ref()
	if len(ref) != 16 || ref != base.Ref() {
		t.Fatalf("invalid deterministic ref %q", ref)
	}
	for _, b := range []byte(ref) {
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			t.Fatalf("non-hex character in ref %q", ref)
		}
	}
	for _, secret := range []string{base.TenantID, base.PrincipalID, base.Operation, base.Key, base.Key[:8]} {
		if strings.Contains(ref, secret) {
			t.Fatalf("ref %q leaked scope component %q", ref, secret)
		}
	}
	for _, other := range []Scope{
		{TenantID: "10000000-0000-4000-8000-000000000002", PrincipalID: base.PrincipalID, Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: "20000000-0000-4000-8000-000000000002", Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: "invitations.get", Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation, Key: "30000000-0000-4000-8000-000000000002"},
	} {
		if other.Ref() == "" || other.Ref() == ref {
			t.Fatalf("distinct scope %+v collided with %q", other, ref)
		}
	}
	for _, invalid := range []Scope{
		{},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation},
		{TenantID: "a|b", PrincipalID: base.PrincipalID, Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: "op\x00x", Key: base.Key},
	} {
		if got := invalid.Ref(); got != "" {
			t.Fatalf("invalid scope %+v produced %q", invalid, got)
		}
	}
}
