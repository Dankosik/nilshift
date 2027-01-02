package bookingrpc_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	bookingrpc "example.com/backend/tests/integration/booking/rpc"
	"example.com/backend/tests/integration/booking/rpc/gen/bookingv1"
)

type trailerStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *trailerStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

func TestBookingRPCValidation(t *testing.T) {
	var nilHandler *bookingrpc.Handler
	createStream := new(trailerStream)
	if _, err := nilHandler.CreateReservation(grpc.NewContextWithServerTransportStream(t.Context(), createStream), &bookingv1.CreateReservationRequest{}); status.Code(err) != codes.Unavailable || !peer.Uncommitted(createStream.trailer) {
		t.Fatalf("nil handler create = (%v, trailer=%v), want Unavailable with uncommitted trailer", err, createStream.trailer)
	}
	getStream := new(trailerStream)
	if _, err := nilHandler.GetReservation(grpc.NewContextWithServerTransportStream(t.Context(), getStream), &bookingv1.GetReservationRequest{}); status.Code(err) != codes.Unavailable || len(getStream.trailer) != 0 {
		t.Fatalf("nil handler get = (%v, trailer=%v), want Unavailable without trailer", err, getStream.trailer)
	}
	var zeroHandler bookingrpc.Handler
	if _, err := zeroHandler.CreateReservation(t.Context(), &bookingv1.CreateReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler create = %v, want Unavailable", err)
	}
	if _, err := zeroHandler.GetReservation(t.Context(), &bookingv1.GetReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler get = %v, want Unavailable", err)
	}

	t.Run("run_validates_server_config_before_db", func(t *testing.T) {
		trust := bearertest.NewIssuer(t).TrustSource(t)
		dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
		owner := bookingrpc.ServerConfig{
			Server: service.Server{
				ListenOn:           "127.0.0.1:8444",
				TimeoutMillis:      2000,
				MaxBytes:           4096,
				MaxConcurrent:      4,
				ShutdownWaitMillis: 3000,
			},
			TLS:      peertest.TLSFiles(dir, "server"),
			Audience: "booking-rpc",
			Peers: map[string]delegation.PeerPolicy{
				"portal.test": {
					CheckHealth: true,
					ClientID:    "booking-portal",
					Methods:     []string{bookingv1.BookingService_GetReservation_FullMethodName},
				},
			},
		}
		err := owner.Run(t.Context(), postgres.Config{}, trust)
		if got, _ := configerr.Diagnostic(err); got != "configuration_invalid component=server field=TimeoutMillis reason=conflict" {
			t.Fatalf("invalid server must precede database validation: %v", err)
		}
		owner.Server.ShutdownWaitMillis = 5000
		if err := owner.Run(t.Context(), postgres.Config{}, trust); !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("valid server must reach database validation: %v", err)
		}
	})
}
