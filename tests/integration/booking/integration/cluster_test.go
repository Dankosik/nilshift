//go:build integration

package booking_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
)

func TestBooking(t *testing.T) {
	switch os.Getenv("TEST_BKG_ROLE") {
	case "booking":
		serveBookingRPCChild(t)
		return
	case "portal":
		serveBookingPortalChild(t)
		return
	}

	cluster := pgtest.Start(t)
	dsn := cluster.AdminDSN("postgres")

	t.Run("Authorization", func(t *testing.T) {
		testBookingAuthorization(t, dsn)
	})
	t.Run("Contention", func(t *testing.T) {
		testBookingContention(t, dsn)
	})
	t.Run("Delegation", func(t *testing.T) {
		testBookingDelegation(t, dsn)
	})
	t.Run("ReservationPages", func(t *testing.T) {
		testBookingReservationPages(t, dsn)
	})

	db := cluster.Provision(t, "..")
	admin, err := pgx.Connect(t.Context(), cluster.AdminDSN("booking"))
	check(t, err)
	resetBooking := func(t *testing.T) {
		t.Helper()
		_, err := admin.Exec(t.Context(), "TRUNCATE app.reservations, app.office_staff, app.customers CASCADE")
		check(t, err)
	}

	t.Run("ProtectedBoundary", func(t *testing.T) {
		testBookingProtectedBoundary(t, cluster, admin)
		resetBooking(t)
	})
	t.Run("ReservationReplicas", func(t *testing.T) {
		testReservationReplicas(t, cluster)
		resetBooking(t)
	})
	t.Run("ReservationQuery", func(t *testing.T) {
		testReservationQuery(t, cluster, db.App)
		resetBooking(t)
	})
	t.Run("SiteMigrations", func(t *testing.T) {
		testSiteMigrations(t, cluster, admin)
	})

	check(t, admin.Close(t.Context()))
	rootAdmin, err := pgx.Connect(t.Context(), dsn)
	check(t, err)
	_, err = rootAdmin.Exec(t.Context(), "DROP DATABASE booking WITH (FORCE)")
	check(t, err)
	_, err = rootAdmin.Exec(t.Context(), "DROP ROLE booking_migrator, booking_app")
	check(t, err)
	check(t, rootAdmin.Close(t.Context()))

	t.Run("Confirmation", func(t *testing.T) {
		testBookingConfirmation(t, cluster)
	})
}

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}
