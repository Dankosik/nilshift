package resenddelivery

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
)

func testRecipients(t *testing.T) *resendhook.Recipients {
	t.Helper()
	recipients, err := resendhook.NewRecipients("resend:test", map[string][]byte{"v1": bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	return recipients
}

func TestAssessAttemptConflictPrecedence(t *testing.T) {
	t.Parallel()
	recipients := testRecipients(t)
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
		name           string
		holdReason     string
		provider       string
		receiptEmailID string
		boundEmailID   string
		deliveryID     string
		recipient      resendhook.Witness
		reason         string
	}{
		{"existing send conflict hold before tag conflict", "send_conflict", "resend", "email", "different-email", otherID, other, "send_conflict"},
		{"existing tag conflict hold blocks matching notice", "tag_conflict", "resend", "email", "email", id, match, "tag_conflict"},
		{"existing recipient conflict hold blocks matching notice", "recipient_conflict", "resend", "email", "email", id, match, "recipient_conflict"},
		{"existing email conflict hold blocks matching notice", "email_conflict", "resend", "email", "email", id, match, "email_conflict"},
		{"tag conflict before recipient conflict", "", "resend", "email", "different-email", otherID, other, "tag_conflict"},
		{"recipient conflict before email conflict", "", "resend", "email", "different-email", id, other, "recipient_conflict"},
		{"different binding", "", "resend", "email", "different-email", id, match, "email_conflict"},
		{"different receipt email", "", "resend", "other-email", "email", id, match, "email_conflict"},
		{"non-resend provider", "", "smtp", "email", "email", id, match, "email_conflict"},
		{"request_changed hold does not block webhook", "request_changed", "resend", "email", "email", id, match, ""},
		{"missing_request hold does not block webhook", "missing_request", "resend", "email", "email", id, match, ""},
		{"unbound pending attempt", "", "", "", "", id, match, ""},
		{"untagged notice matches bound delivery", "", "resend", "email", "email", "", match, ""},
		{"matching binding", "", "resend", "email", "email", id, match, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			notice := resendhook.Delivery{
				DeliveryID: tc.deliveryID,
				EmailID:    "email",
				Recipient:  tc.recipient,
			}
			attempt := lockedAttempt{
				deliveryID:     id,
				recipient:      match,
				provider:       tc.provider,
				receiptEmailID: tc.receiptEmailID,
				holdReason:     tc.holdReason,
				boundEmailID:   tc.boundEmailID,
			}
			if got := (Tracker{Recipients: recipients}).conflict(attempt, notice); got != tc.reason {
				t.Fatalf("conflict = %q, want %q", got, tc.reason)
			}
		})
	}
}

func TestApplyTxRejectsInvalidNoticeBeforeDB(t *testing.T) {
	t.Parallel()
	recipients := testRecipients(t)
	witness, err := recipients.Witness("match@example.test")
	if err != nil {
		t.Fatal(err)
	}
	base := resendhook.Notice{
		SourceID: recipients.SourceID(),
		EventID:  "evt_1",
		Type:     resendhook.Delivered,
		Delivery: resendhook.Delivery{
			EmailID:    "re_email_1",
			DeliveryID: "43b28ffa-58bb-4432-8a58-cbb546f4e492",
			OccurredAt: time.Date(2026, 3, 4, 18, 35, 12, 0, time.UTC),
			Recipient:  witness,
		},
	}
	for _, tc := range []struct {
		name    string
		tracker Tracker
		mutate  func(*resendhook.Notice)
	}{
		{"nil_recipients", Tracker{}, func(*resendhook.Notice) {}},
		{"zero_recipients_empty_source", Tracker{Recipients: &resendhook.Recipients{}}, func(n *resendhook.Notice) { n.SourceID = "" }},
		{"empty_source", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.SourceID = "" }},
		{"wrong_source", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.SourceID = "resend:other" }},
		{"unsupported_event_type", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.Type = "email.bounced" }},
		{"zero_occurred_at", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.Delivery.OccurredAt = time.Time{} }},
		{"invalid_email_id", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.Delivery.EmailID = "bad email" }},
		{"empty_recipient", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.Delivery.Recipient = nil }},
		{"invalid_delivery_uuid", Tracker{Recipients: recipients}, func(n *resendhook.Notice) { n.Delivery.DeliveryID = "not-a-uuid" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			notice := base
			tc.mutate(&notice)
			decision, err := tc.tracker.ApplyTx(t.Context(), nil, notice)
			want := Decision{Outcome: Blocked, Reason: ReasonInvalidSourceOrProjection}
			if err != nil || decision != want {
				t.Fatalf("ApplyTx(%s) = (%+v, %v), want (%+v, nil)", tc.name, decision, err, want)
			}
		})
	}

	tracker := Tracker{Recipients: recipients}
	for _, tc := range []struct {
		name       string
		eventType  string
		deliveryID string
	}{
		{"valid_delivered_tagged", resendhook.Delivered, base.Delivery.DeliveryID},
		{"valid_sent_untagged", resendhook.Sent, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			notice := base
			notice.Type = tc.eventType
			notice.Delivery.DeliveryID = tc.deliveryID
			if !tracker.validNotice(notice) {
				t.Fatalf("validNotice(%s) = false, want true", tc.name)
			}
		})
	}
}

func TestLockedAttemptAlreadySatisfies(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		attempt   lockedAttempt
		eventType string
		want      bool
	}{
		{"delivered_satisfies_delivered", lockedAttempt{delivered: true}, resendhook.Delivered, true},
		{"delivered_satisfies_sent", lockedAttempt{delivered: true}, resendhook.Sent, true},
		{"accepted_satisfies_sent", lockedAttempt{boundEmailID: "re_1", receiptEmailID: "re_1"}, resendhook.Sent, true},
		{"accepted_does_not_satisfy_delivered", lockedAttempt{boundEmailID: "re_1", receiptEmailID: "re_1"}, resendhook.Delivered, false},
		{"partial_binding_does_not_satisfy_sent", lockedAttempt{boundEmailID: "re_1"}, resendhook.Sent, false},
		{"partial_receipt_does_not_satisfy_sent", lockedAttempt{receiptEmailID: "re_1"}, resendhook.Sent, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.attempt.alreadySatisfies(tc.eventType); got != tc.want {
				t.Fatalf("alreadySatisfies(%q) = %t, want %t", tc.eventType, got, tc.want)
			}
		})
	}
}

func TestEvaluateAttemptPrecedence(t *testing.T) {
	t.Parallel()
	recipients := testRecipients(t)
	tracker := Tracker{Recipients: recipients}
	matchRecipient, err := recipients.Witness("alice@example.test")
	if err != nil {
		t.Fatal(err)
	}
	otherRecipient, err := recipients.Witness("bob@example.test")
	if err != nil {
		t.Fatal(err)
	}
	msg := mail.Message{
		DeliveryID: "43b28ffa-58bb-4432-8a58-cbb546f4e492",
		From:       "sender@example.test",
		To:         "alice@example.test",
		Subject:    "Welcome",
		Text:       "Hello",
	}
	matchRequest, err := recipients.RequestWitness(msg)
	if err != nil {
		t.Fatal(err)
	}
	changedMsg := msg
	changedMsg.Subject = "Changed"
	otherRequest, err := recipients.RequestWitness(changedMsg)
	if err != nil {
		t.Fatal(err)
	}
	ready := mailworker.Ready("alice@example.test", mailtemplate.Rendered{Subject: "Welcome", Text: "Hello"})
	now := time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)

	t.Run("expired_takes_precedence_over_hold", func(t *testing.T) {
		t.Parallel()
		attempt := authorizedAttempt{
			recipient:    otherRecipient,
			request:      otherRequest,
			authorizedAt: now.Add(-resend.IdempotencyWindow),
			dbNow:        now,
			readAt:       now,
			held:         true,
		}
		got := tracker.evaluateAttempt(ready, attempt, matchRecipient, matchRequest)
		reason, ok := got.prepared.CancelReason()
		if !ok || reason != "expired" || got.holdReason != "" {
			t.Fatalf("evaluateAttempt(expired) = (%+v), want Cancel(%q) without hold", got, "expired")
		}
	})

	t.Run("held_retries_before_witness_checks", func(t *testing.T) {
		t.Parallel()
		attempt := authorizedAttempt{
			recipient:    otherRecipient,
			request:      otherRequest,
			authorizedAt: now.Add(-time.Hour),
			dbNow:        now,
			readAt:       now,
			held:         true,
		}
		got := tracker.evaluateAttempt(ready, attempt, matchRecipient, matchRequest)
		if !errors.Is(got.prepared.RetryErr(), mailworker.ErrSourceUnavailable) || got.holdReason != "" {
			t.Fatalf("evaluateAttempt(held) = (%+v), want Retry(ErrSourceUnavailable) without hold", got)
		}
	})

	t.Run("recipient_changed_before_request_changed", func(t *testing.T) {
		t.Parallel()
		attempt := authorizedAttempt{
			recipient:    otherRecipient,
			request:      otherRequest,
			authorizedAt: now.Add(-time.Hour),
			dbNow:        now,
			readAt:       now,
		}
		got := tracker.evaluateAttempt(ready, attempt, matchRecipient, matchRequest)
		reason, ok := got.prepared.CancelReason()
		if !ok || reason != "recipient_changed" || got.holdReason != "" {
			t.Fatalf("evaluateAttempt(recipient_changed) = (%+v), want Cancel(%q) without hold", got, "recipient_changed")
		}
	})

	t.Run("missing_request_holds_and_cancels", func(t *testing.T) {
		t.Parallel()
		attempt := authorizedAttempt{
			recipient:    matchRecipient,
			request:      nil,
			authorizedAt: now.Add(-time.Hour),
			dbNow:        now,
			readAt:       now,
		}
		got := tracker.evaluateAttempt(ready, attempt, matchRecipient, matchRequest)
		reason, ok := got.prepared.CancelReason()
		if !ok || reason != "missing_request" || got.holdReason != "missing_request" {
			t.Fatalf("evaluateAttempt(missing_request) = (%+v), want Cancel+Hold(%q)", got, "missing_request")
		}
	})

	t.Run("request_changed_holds_and_cancels", func(t *testing.T) {
		t.Parallel()
		attempt := authorizedAttempt{
			recipient:    matchRecipient,
			request:      otherRequest,
			authorizedAt: now.Add(-time.Hour),
			dbNow:        now,
			readAt:       now,
		}
		got := tracker.evaluateAttempt(ready, attempt, matchRecipient, matchRequest)
		reason, ok := got.prepared.CancelReason()
		if !ok || reason != "request_changed" || got.holdReason != "request_changed" {
			t.Fatalf("evaluateAttempt(request_changed) = (%+v), want Cancel+Hold(%q)", got, "request_changed")
		}
	})

	t.Run("valid_attempt_stays_ready", func(t *testing.T) {
		t.Parallel()
		attempt := authorizedAttempt{
			recipient:    matchRecipient,
			request:      matchRequest,
			authorizedAt: now.Add(-time.Hour),
			dbNow:        now,
			readAt:       now,
		}
		got := tracker.evaluateAttempt(ready, attempt, matchRecipient, matchRequest)
		if !got.prepared.IsReady() || got.holdReason != "" {
			t.Fatalf("evaluateAttempt(valid) = (%+v), want Ready without hold", got)
		}
	})
}

func TestEventNoticeDecoding(t *testing.T) {
	t.Parallel()
	recipients := testRecipients(t)
	witness, err := recipients.Witness("alice@example.test")
	if err != nil {
		t.Fatal(err)
	}
	wantDelivery := resendhook.Delivery{
		EmailID:    "re_42",
		DeliveryID: "43b28ffa-58bb-4432-8a58-cbb546f4e492",
		OccurredAt: time.Date(2026, 3, 4, 18, 35, 12, 0, time.UTC),
		Recipient:  witness,
	}
	raw, err := json.Marshal(wantDelivery)
	if err != nil {
		t.Fatal(err)
	}

	got := eventNotice(ingest.Receipt{
		SourceID:   "resend:test",
		EventID:    "evt_1",
		Type:       resendhook.Delivered,
		Version:    resendhook.ProjectionVersion,
		Projection: raw,
	})
	if got.SourceID != "resend:test" || got.EventID != "evt_1" || got.Type != resendhook.Delivered ||
		got.Delivery.EmailID != wantDelivery.EmailID || got.Delivery.DeliveryID != wantDelivery.DeliveryID ||
		!got.Delivery.OccurredAt.Equal(wantDelivery.OccurredAt) || !recipients.Match(got.Delivery.Recipient, witness) {
		t.Fatalf("eventNotice(valid) = %+v", got)
	}

	wrongVersion := eventNotice(ingest.Receipt{
		SourceID:   "resend:test",
		EventID:    "evt_2",
		Type:       resendhook.Delivered,
		Version:    resendhook.ProjectionVersion + 1,
		Projection: raw,
	})
	if wrongVersion.SourceID != "" || wrongVersion.EventID != "" || wrongVersion.Type != "" || wrongVersion.Delivery.EmailID != "" {
		t.Fatalf("eventNotice(wrong version) = %+v, want zero Notice", wrongVersion)
	}

	badJSON := eventNotice(ingest.Receipt{
		SourceID:   "resend:test",
		EventID:    "evt_3",
		Type:       resendhook.Delivered,
		Version:    resendhook.ProjectionVersion,
		Projection: []byte(`{"email_id":`),
	})
	if badJSON.SourceID != "" || badJSON.EventID != "" || badJSON.Type != "" || badJSON.Delivery.EmailID != "" {
		t.Fatalf("eventNotice(bad JSON) = %+v, want zero Notice", badJSON)
	}
}
