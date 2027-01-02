package resendpost_test

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/resendpost"
)

func TestRotationRequiresEverySigningKeyBeforeIntake(t *testing.T) {
	dir := t.TempDir()
	put := func(name, value string) string {
		path := dir + "/" + name
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	source := resendhook.Source{SourceID: "rentals:test", RecipientKeyFiles: map[string]string{"active": put("recipient", strings.Repeat("x", 32))}}
	keys := []string{put("old", "whsec_"+base64.StdEncoding.EncodeToString([]byte("previous-key"))), dir + "/private-signing-key"}
	sub, err := resendpost.Prepare(source, keys)
	detail, ok := configerr.Details(err)
	if sub != nil || !ok || detail.Field != "SigningSecretFiles" || detail.Reason != "unreadable" || strings.Contains(err.Error(), dir) {
		t.Fatalf("missing key reported as %+v", detail)
	}
	put("private-signing-key", "whsec_"+base64.StdEncoding.EncodeToString([]byte("replacement-key")))
	sub, err = resendpost.Prepare(source, keys)
	if err != nil || sub == nil {
		t.Fatalf("prepared rotation: %v", err)
	}
	var log strings.Builder
	slog.New(slog.NewJSONHandler(&log, nil)).Info("ready", "subscription", sub)
	if got := fmt.Sprintf("%v|%+v|%#v", sub, sub, sub); got != "[redacted]|[redacted]|resendpost.Subscription{[redacted]}" {
		t.Fatalf("subscription formatting = %q", got)
	}
	if !strings.Contains(log.String(), `"subscription":"[redacted]"`) ||
		strings.Contains(log.String(), "previous-key") || strings.Contains(log.String(), "replacement-key") {
		t.Fatalf("subscription log not redacted: %s", log.String())
	}
	emptySub, err := resendpost.Prepare(source, nil)
	detail, ok = configerr.Details(err)
	if emptySub != nil || !ok || detail.Field != "SigningSecretFiles" || detail.Reason != "invalid" {
		t.Fatalf("empty signing secrets = (%v, %+v, %v), want SigningSecretFiles invalid", emptySub, detail, err)
	}
	var nilSub *resendpost.Subscription
	for _, uninit := range []*resendpost.Subscription{nilSub, {}} {
		build := uninit.SignedPOST(nil, "POST /hooks", 1024, time.Second)
		if pattern, handler, err := build(t.Context()); pattern != "" || handler != nil || !errors.Is(err, ingest.ErrConfig) {
			t.Fatalf("uninitialized SignedPOST = (%q, %v, %v), want ErrConfig", pattern, handler, err)
		}
	}
	build := sub.SignedPOST(postgrestest.ClosedPool(t), "POST /hooks", 1024, time.Second)
	if pattern, handler, err := build(t.Context()); pattern != "" || handler != nil || err == nil || errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("SignedPOST on closed pool = (%q, %v, %v), want empty pattern and non-ErrConfig access failure", pattern, handler, err)
	}
}
