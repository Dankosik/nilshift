package timetable_test

import (
	"context"
	"encoding/json/v2"
	"maps"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/managedhttp"
	"example.com/backend/timetable"
	pb "example.com/backend/timetable/gen/timetablev1"
)

type seats struct {
	pb.UnimplementedSeatsServiceServer
}

func (seats) GetSeats(context.Context, *pb.GetSeatsRequest) (*pb.GetSeatsResponse, error) {
	return &pb.GetSeatsResponse{Available: 8}, nil
}

type forecast struct {
	pb.UnimplementedForecastServiceServer
	hold    chan struct{}
	entered chan struct{}
}

func (f forecast) GetDelay(ctx context.Context, _ *pb.GetDelayRequest) (*pb.GetDelayResponse, error) {
	select {
	case <-f.hold:
		close(f.entered)
		<-ctx.Done()
		return nil, ctx.Err()
	default:
		return &pb.GetDelayResponse{Minutes: 12}, nil
	}
}

func TestTimetable(t *testing.T) {
	addr := peertest.StartServer(t, func(g *grpc.Server) {
		healthpb.RegisterHealthServer(g, health.NewServer())
		pb.RegisterSeatsServiceServer(g, seats{})
	})
	t.Run("without forecast", func(t *testing.T) {
		url := start(t, addr, nil)
		check(t, url, "/schedule", 200, map[string]int32{"seats": 8})
		check(t, url, "/schedule?exact", 503, nil)
	})
	t.Run("forecast lost", func(t *testing.T) {
		f := forecast{hold: make(chan struct{}), entered: make(chan struct{})}
		var server *grpc.Server
		target := peertest.StartServer(t, func(g *grpc.Server) {
			server = g
			pb.RegisterForecastServiceServer(g, f)
		})
		url := start(t, addr, &service.Peer{Target: target, TimeoutMillis: 1000})
		check(t, url, "/schedule?exact", 200, map[string]int32{"seats": 8, "minutes": 12})
		close(f.hold)
		done := make(chan struct{})
		go func() {
			defer close(done)
			select {
			case <-f.entered:
				server.Stop()
			case <-t.Context().Done():
			}
		}()
		check(t, url, "/schedule", 200, map[string]int32{"seats": 8})
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("forecast request did not reach service")
		}
		check(t, url, "/schedule?exact", 503, nil)
		check(t, url, "/readyz", 200, nil)
	})
}

func start(t *testing.T, addr string, delay *service.Peer) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := timetable.Config{
		Profile: "local", ListenOn: l.Addr().String(), TimeoutMillis: 1600, MaxBytes: 4096, MaxConcurrent: 2,
		Seats: service.Peer{Target: addr, TimeoutMillis: 400}, Forecast: delay,
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	stopped := make(chan error, 1)
	go func() { stopped <- managedhttp.RunLocal(ctx, "timetable", c, timetable.Mount) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	url := "http://" + c.ListenOn
	_, err = backoff.Retry(ctx, func() (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/readyz", http.NoBody)
		if err != nil {
			return 0, err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return 0, context.DeadlineExceeded
		}
		return 200, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	return url
}

func check(t *testing.T, url, path string, status int, want map[string]int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+path, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		t.Fatalf("%s: HTTP %d", path, res.StatusCode)
	}
	if want != nil {
		var got map[string]int32
		if err := json.UnmarshalRead(res.Body, &got); err != nil || !maps.Equal(got, want) {
			t.Fatalf("%s: %v %v", path, got, err)
		}
	}
}
