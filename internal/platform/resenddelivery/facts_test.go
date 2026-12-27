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
		name          string
		holdReason    string
		apiDeliveryID string
		recipient     resendhook.Witness
		boundEmailID  string
		outcome       Outcome
		reason        string
		writeHold     bool
	}{
		{"existing hold before tag conflict", "send_conflict", otherID, other, "different-email", Blocked, "send_conflict", false},
		{"tag conflict before recipient conflict", "", otherID, other, "different-email", Blocked, "tag_conflict", true},
		{"recipient conflict before email conflict", "", id, other, "different-email", Blocked, "recipient_conflict", true},
		{"email conflict before recorded delivery", "", id, match, "different-email", Blocked, "email_conflict", true},
		{"matching recorded delivery", "", id, match, "email", AlreadyApplied, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := Observation{
				recipients:    recipients,
				notice:        resendhook.Delivery{DeliveryID: id, EmailID: "email", Recipient: match},
				apiDeliveryID: tc.apiDeliveryID,
			}
			attempt := lockedAttempt{
				recipient:      tc.recipient,
				provider:       "resend",
				receiptEmailID: "email",
				holdReason:     tc.holdReason,
				boundEmailID:   tc.boundEmailID,
				delivered:      true,
			}
			want := Decision{Outcome: tc.outcome, DeliveryID: id, Reason: tc.reason}
			got, writeHold := o.assessAttempt(id, attempt)
			if got != want || writeHold != tc.writeHold {
				t.Fatalf("decision = %+v, write hold = %t, want %+v and %t", got, writeHold, want, tc.writeHold)
			}
		})
	}
}
