package app

import (
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/booking"
	"example.com/backend/tests/integration/booking/internal/access"
	"example.com/backend/tests/integration/booking/internal/svc"
)

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "booking", ServiceName: "booking-api", StartupTimeout: 3 * time.Second,
		Scope: access.ScopeRead, Writes: []postgres.WriteBudget{svc.Writes()},
	}
}

func Main(delivery *booking.Delivery) {
	bearerapi.MainPrepared(Options(), booking.Prepare(delivery))
}
