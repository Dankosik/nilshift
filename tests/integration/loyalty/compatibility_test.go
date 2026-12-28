//go:build integration

package loyalty_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/tests/fixtures/pgtest"
	salesv1 "example.com/backend/tests/integration/loyalty/internal/gen/sales/v1"
)

const subject = "sales.paid.v1"

func TestPaidCompatibility(t *testing.T) {
	previous := event.Proto(subject, func(_ event.Occurrence, p *salesv1.PreviousPaid) bool {
		return p.GetMemberId() != "" && p.GetCents() > 0
	})
	current := event.Proto(subject, func(_ event.Occurrence, p *salesv1.Paid) bool {
		return p.GetMemberId() != "" && p.GetCents() > 0
	})
	oldReader := inbox.Handle("loyalty", previous.Decode, func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, id event.Identity, sale *salesv1.PreviousPaid) error {
		return credit(ctx, tx, id.Entity, sale.GetMemberId(), sale.GetCents()/100)
	})
	newReader := inbox.Handle("loyalty", current.Decode, func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, id event.Identity, sale *salesv1.Paid) error {
		points := sale.GetCents() / 100
		if sale.GetDoublePoints() {
			points *= 2
		}
		return credit(ctx, tx, id.Entity, sale.GetMemberId(), points)
	})

	sale := func(id string) event.Occurrence { return event.Occurrence{Entity: id, OccurredAt: time.Now()} }
	before, err := previous.Encode(uuid.NewV7().String(), sale("before"), &salesv1.PreviousPaid{MemberId: "alice", Cents: 1299})
	check(t, err)
	ordinary, err := current.Encode(uuid.NewV7().String(), sale("ordinary"), &salesv1.Paid{MemberId: "alice", Cents: 1299})
	check(t, err)
	campaign, err := current.Encode(uuid.NewV7().String(), sale("campaign"), &salesv1.Paid{MemberId: "alice", Cents: 1299, DoublePoints: true})
	check(t, err)

	const campaignPoints = 24
	pg := pgtest.Start(t)
	t.Run("current_reader", func(t *testing.T) {
		deliver := deliveries(t, pg, "currentreader")
		wantPoints(t, deliver(newReader, before), 12)
		wantPoints(t, deliver(newReader, ordinary), 12)
		wantPoints(t, deliver(newReader, campaign), campaignPoints)
		wantPoints(t, deliver(newReader, campaign), campaignPoints)
	})
	t.Run("previous_reader_before_activation", func(t *testing.T) {
		deliver := deliveries(t, pg, "previousreader")
		wantPoints(t, deliver(oldReader, ordinary), 12)
		wantPoints(t, deliver(newReader, ordinary), 12)
	})
	t.Run("incompatible_campaign_survives_upgrade", func(t *testing.T) {
		deliver := deliveries(t, pg, "mixed")
		credited := deliver(oldReader, campaign)
		if campaignPoints-credited != 12 {
			t.Fatalf("expected a 12-point shortfall, credited %d of %d", credited, campaignPoints)
		}
		t.Logf("incompatible reader acknowledged %d of %d points", credited, campaignPoints)
		wantPoints(t, deliver(newReader, campaign), credited)
	})
}

func wantPoints(t *testing.T, got, want int) {
	t.Helper()
	if got != want {
		t.Errorf("acknowledged %d points, want %d", got, want)
	}
}

func credit(ctx context.Context, tx pgx.Tx, sale, member string, points int32) error {
	_, err := tx.Exec(ctx, "INSERT INTO app.credits (sale_id,member_id,points) VALUES ($1,$2,$3)", sale, member, points)
	return err
}
