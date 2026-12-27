package timetable

import (
	"net/http"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	pb "example.com/backend/timetable/gen/timetablev1"
)

type Config struct {
	managedhttp.Config `yaml:",inline"`
	Seats              service.Peer  `yaml:"Seats"`
	Forecast           *service.Peer `yaml:"Forecast"`
}

func Mount(mux *http.ServeMux, c Config, life *proc.Scope) error {
	seats, err := peerclient.Local(life, c.LocalConfig, "seats", c.Seats)
	if err != nil {
		return err
	}
	if err := life.Require(peerclient.Health(seats)); err != nil {
		return err
	}
	schedule := pb.NewSeatsServiceClient(seats)
	var forecast pb.ForecastServiceClient
	if c.Forecast != nil {
		delay, err := peerclient.Local(life, c.LocalConfig, "forecast", *c.Forecast)
		if err != nil {
			return err
		}
		forecast = pb.NewForecastServiceClient(delay)
	}
	mux.HandleFunc("GET /schedule", func(w http.ResponseWriter, r *http.Request) {
		reply, err := schedule.GetSeats(r.Context(), &pb.GetSeatsRequest{})
		if err != nil {
			web.DependencyUnavailable(w)
			return
		}
		result := map[string]int32{"seats": reply.GetAvailable()}
		if forecast != nil {
			delay, err := forecast.GetDelay(r.Context(), &pb.GetDelayRequest{})
			if err == nil {
				result["minutes"] = delay.GetMinutes()
			}
		}
		if _, ok := result["minutes"]; !ok && r.URL.Query().Has("exact") {
			web.DependencyUnavailable(w)
			return
		}
		web.JSON(w, http.StatusOK, result)
	})
	return nil
}
