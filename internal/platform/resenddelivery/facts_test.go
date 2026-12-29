package resenddelivery

import (
	"bytes"
	"testing"

	"example.com/backend/internal/platform/webhook/resendhook"
)

func TestAssessAttemptConflictPrecedence(t *testing.T) {
	recipients, err := resendhook.NewRecipients("resend:test", map[string][]byte{"v1": bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	match, err := recipients.Witness("match@example.test")
	if err != nil {
		t.Fatal(err)
	}
	other, err := recipients.Witness("other@example.test")
	if err != nil {
		t.Fatal(err)
	}
	const id = "43b28ffa-58bb-4432-8a58-cbb546f4e492"
	const otherID = "786dd3a9-05f9-4c79-8cf9-ec22ae33e9a1"
	for _, tc := range []struct {
		name         string
		holdReason   string
		deliveryID   string
		recipient    resendhook.Witness
		boundEmailID string
		reason       string
	}{
		{"existing hold before tag conflict", "send_conflict", otherID, other, "different-email", "send_conflict"},
		{"tag conflict before recipient conflict", "", otherID, other, "different-email", "tag_conflict"},
		{"recipient conflict before email conflict", "", id, other, "different-email", "recipient_conflict"},
		{"different binding", "", id, match, "different-email", "email_conflict"},
		{"matching binding", "", id, match, "email", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notice := resendhook.Delivery{
				DeliveryID: tc.deliveryID, EmailID: "email", Recipient: tc.recipient,
			}
			attempt := lockedAttempt{
				deliveryID:     id,
				recipient:      match,
				provider:       "resend",
				receiptEmailID: "email",
				holdReason:     tc.holdReason,
				boundEmailID:   tc.boundEmailID,
			}
			if got := (Tracker{Recipients: recipients}).conflict(attempt, notice); got != tc.reason {
				t.Fatalf("conflict = %q, want %q", got, tc.reason)
			}
		})
	}
}
