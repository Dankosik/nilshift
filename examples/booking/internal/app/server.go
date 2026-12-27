package app

import (
	"time"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/access"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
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
