package inboxmigrate_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/platform/inbox/migrate"
)

func TestOrderedProfilesDifferOnlyInContinuationRequirement(t *testing.T) {
	plain := inboxmigrate.VerifyOrderedSQL
	publishing := inboxmigrate.VerifyOrderedPublicationSQL
	if !strings.Contains(plain, "false AS publishes") || !strings.Contains(publishing, "true AS publishes") {
		t.Fatal("ordered verification selected the wrong continuation profile")
	}
	if strings.Replace(plain, "false AS publishes", "true AS publishes", 1) != publishing {
		t.Fatal("ordered profiles disagree on the shared revision contract")
	}
}
