//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"slices"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/strict"
)

type invitation struct {
	ID        string `json:"id"`
	Team      string `json:"team_id"`
	Principal string `json:"created_by"`
	Email     string `json:"email"`
	Revoked   bool   `json:"access_revoked"`
}

type snapshot struct {
	Invitations                []invitation
	receipts, deliveries, jobs []string
}

func (s *site) observe(t *testing.T) snapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var state snapshot
	err := s.observer.QueryRow(ctx, `SELECT
		(SELECT jsonb_agg(i ORDER BY id) FROM app.invitations i),
		ARRAY(SELECT to_jsonb(r)::text FROM app.request_receipt r ORDER BY tenant_id, principal_id, operation, idempotency_key),
		ARRAY(SELECT to_jsonb(d)::text FROM app.mail_deliveries d ORDER BY delivery_id),
		ARRAY(SELECT to_jsonb(j)::text FROM app.river_job j ORDER BY id)`).
		Scan(&state.Invitations, &state.receipts, &state.deliveries, &state.jobs)
	if err != nil {
		t.Fatalf("read invitation snapshot: %T", err)
	}
	return state
}

func (s snapshot) requireEmpty(t *testing.T) {
	t.Helper()
	s.requireCounts(t, 0)
}

func (s snapshot) requireCounts(t *testing.T, want int) {
	t.Helper()
	if len(s.Invitations) != want || len(s.receipts) != want || len(s.deliveries) != want || len(s.jobs) != want {
		t.Fatalf("invitations=%d receipts=%d deliveries=%d jobs=%d, want %d each", len(s.Invitations), len(s.receipts), len(s.deliveries), len(s.jobs), want)
	}
}

func (s snapshot) requireCreate(t *testing.T) string {
	t.Helper()
	s.requireCounts(t, 1)
	id := s.Invitations[0].ID
	if !strict.ValidUUID(id) || s.Invitations[0] != (invitation{ID: id, Team: team, Principal: principal, Email: email}) {
		t.Fatal("wrong invitation or owner")
	}
	var receipt struct {
		Team              string `json:"tenant_id"`
		Principal         string `json:"principal_id"`
		Operation         string `json:"operation"`
		Key               string `json:"idempotency_key"`
		ComparisonVersion int    `json:"comparison_version"`
		Intent            string `json:"intent"`
		ResponseVersion   int    `json:"response_version"`
		Status            int    `json:"http_status"`
		Response          struct {
			ID string `json:"id"`
		} `json:"response"`
		AcceptedAt time.Time `json:"accepted_at"`
	}
	if json.Unmarshal([]byte(s.receipts[0]), &receipt, json.RejectUnknownMembers(true)) != nil ||
		receipt.Team != team || receipt.Principal != principal || receipt.Operation != "invitations.create" || receipt.Key != key ||
		receipt.ComparisonVersion != 1 || receipt.Intent != email || receipt.ResponseVersion != 1 ||
		receipt.Status != 201 || receipt.Response.ID != id || receipt.AcceptedAt.IsZero() {
		t.Fatal("wrong invitation receipt scope, intent or decision")
	}
	var delivery struct {
		ID     string `json:"delivery_id"`
		Key    string `json:"delivery_key"`
		Kind   string `json:"source_kind"`
		Source string `json:"source_id"`
		Status string `json:"status"`
		Job    *int64 `json:"river_job_id"`
	}
	if json.Unmarshal([]byte(s.deliveries[0]), &delivery) != nil || !strict.ValidUUID(delivery.ID) ||
		delivery.Key != "invitation:"+id || delivery.Kind != "invitation" || delivery.Source != id ||
		delivery.Status != "pending" || delivery.Job != nil {
		t.Fatal("expected a pending delivery for this invitation")
	}
	var job struct {
		ID      int64  `json:"id"`
		Kind    string `json:"kind"`
		Queue   string `json:"queue"`
		State   string `json:"state"`
		Attempt int    `json:"attempt"`
		Args    struct {
			DeliveryID string `json:"delivery_id"`
		} `json:"args"`
	}
	if json.Unmarshal([]byte(s.jobs[0]), &job) != nil || job.ID <= 0 || job.Kind != "mail_send_v1" ||
		job.Queue != "mail" || job.State != "available" || job.Attempt != 0 || job.Args.DeliveryID != delivery.ID {
		t.Fatal("expected an available, unattempted mail job linked to this delivery")
	}
	return id
}

func (s snapshot) requireSame(t *testing.T, after snapshot) {
	t.Helper()
	if !slices.Equal(s.Invitations, after.Invitations) {
		t.Errorf("invitations changed (%d to %d rows)", len(s.Invitations), len(after.Invitations))
	}
	if !slices.Equal(s.receipts, after.receipts) {
		t.Errorf("receipts changed (%d to %d rows)", len(s.receipts), len(after.receipts))
	}
	if !slices.Equal(s.deliveries, after.deliveries) {
		t.Errorf("deliveries changed (%d to %d rows)", len(s.deliveries), len(after.deliveries))
	}
	if !slices.Equal(s.jobs, after.jobs) {
		t.Errorf("jobs changed (%d to %d rows)", len(s.jobs), len(after.jobs))
	}
}
