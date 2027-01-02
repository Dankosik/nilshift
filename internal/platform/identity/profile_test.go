package identity_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/identity"
)

func TestProfileNames(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", " ", " app", "app ", "a\nb", "a\xff"} {
		if err := (identity.Profile{ClientID: name, Audience: "api"}).Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("Profile accepted invalid ClientID %q: %v", name, err)
		}
		if err := (identity.Profile{ClientID: "web", Audience: name}).Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("Profile accepted invalid Audience %q: %v", name, err)
		}
		if err := (identity.DelegatedProfile{DelegatorClientID: name, Audience: "api"}).Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("DelegatedProfile accepted invalid DelegatorClientID %q: %v", name, err)
		}
		if err := (identity.DelegatedProfile{DelegatorClientID: "portal", Audience: name}).Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("DelegatedProfile accepted invalid Audience %q: %v", name, err)
		}
	}
	if err := (identity.Profile{ClientID: "tenant app", Audience: "my api"}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, badDelegator := range []string{"tenant app", "tenant\u00a0app"} {
		if err := (identity.DelegatedProfile{DelegatorClientID: badDelegator, Audience: "api"}).Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Fatalf("DelegatedProfile accepted whitespace in %q: %v", badDelegator, err)
		}
	}
}

func TestScopeTokenAlphabet(t *testing.T) {
	t.Parallel()
	if !identity.ValidScope("!orders:read~") {
		t.Fatal("rejected permitted scope punctuation")
	}
	for _, scope := range []string{"", "read write", "read\"write", "read\\write", "read\x7f", "read\xff"} {
		if identity.ValidScope(scope) {
			t.Errorf("accepted invalid scope token %q", scope)
		}
	}
}

func TestAccessHasAllScopes(t *testing.T) {
	t.Parallel()
	access := identity.Access{Scope: "read write audit"}
	for _, tt := range []struct {
		name     string
		required []string
		want     bool
	}{
		{name: "extra_grant", required: []string{"write", "read"}, want: true},
		{name: "missing_grant", required: []string{"read", "delete"}},
		{name: "partial_grant", required: []string{"read", "aud"}},
		{name: "empty_entry", required: []string{"read", ""}},
		{name: "empty_requirements", required: []string{}},
		{name: "nil_requirements"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := access.HasAllScopes(tt.required); got != tt.want {
				t.Fatalf("HasAllScopes(%q) = %t, want %t", tt.required, got, tt.want)
			}
		})
	}
}

func TestAccessHasExactScopes(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		scope string
		want  []string
		match bool
	}{
		{name: "same_set", scope: "read write read", want: []string{"write", "read", "write"}, match: true},
		{name: "unexpected_scope", scope: "read write", want: []string{"read"}},
		{name: "missing_scope", scope: "read", want: []string{"read", "write"}},
		{name: "partial_scope", scope: "read_all", want: []string{"read"}},
		{name: "empty_requested_element", scope: "read", want: []string{"read", ""}},
		{name: "empty_granted_element", scope: "read  write", want: []string{"read", "write"}},
		{name: "empty_grant_and_request"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			access := identity.Access{Scope: tt.scope}
			if got := access.HasExactScopes(tt.want); got != tt.match {
				t.Fatalf("HasExactScopes(%q) for %q = %t, want %t", tt.want, tt.scope, got, tt.match)
			}
		})
	}
}
