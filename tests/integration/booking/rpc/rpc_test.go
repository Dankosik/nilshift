package bookingrpc_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/service"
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

	t.Run("new_server_validates_server_config_before_db", func(t *testing.T) {
		var connects atomic.Int32
		cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/test?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
			connects.Add(1)
			return errors.New("unexpected connect")
		}
		noTouchPool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer noTouchPool.Close()

		trust := bearertest.NewTrustServer(t, http.NotFound)
		_, err = bookingrpc.NewServer(t.Context(), bookingrpc.ServerConfig{
			Server: service.Server{
				ListenOn:           "127.0.0.1:8444",
				TimeoutMillis:      2000,
				MaxBytes:           4096,
				MaxConcurrent:      4,
				ShutdownWaitMillis: 3000,
			},
			Audience: "booking-rpc",
			Peers: map[string]delegation.PeerPolicy{
				"portal.test": {
					ClientID: "booking-portal",
					Methods:  []string{bookingv1.BookingService_GetReservation_FullMethodName},
				},
			},
		}, trust, noTouchPool)
		if err == nil {
			t.Fatal("accepted invalid Server config")
		}
		if connects.Load() != 0 {
			t.Fatalf("NewServer touched database %d times before validating Server config", connects.Load())
		}
	})
}
