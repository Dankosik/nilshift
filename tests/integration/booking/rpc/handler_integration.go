//go:build integration

package bookingrpc

import "example.com/backend/tests/integration/booking/internal/svc"

func NewIntegrationHandler(reservations svc.Reservations) *Handler {
	return &Handler{reservations: reservations}
}
