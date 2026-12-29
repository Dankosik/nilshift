package main

import (
	"net/http"

	"example.com/backend/examples/http/internal/api"
	"example.com/backend/internal/platform/httpapi"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func main() {
	httpapi.Main("shipping", "examples/http/cmd/api/local.yaml", mount)
}

type shipping struct{ limit int64 }

func mount(mux *http.ServeMux, cfg service.LocalConfig) {
	api.HandlerWithOptions(shipping{cfg.MaxBytes}, api.StdHTTPServerOptions{BaseRouter: mux, ErrorHandlerFunc: web.BindingError})
}

func (s shipping) Quote(w http.ResponseWriter, r *http.Request) {
	var parcel api.Parcel
	if !web.Decode(w, r, s.limit, &parcel) {
		return
	}
	if parcel.Grams < 1 || parcel.Grams > 30000 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	extraKilos := (parcel.Grams - 1) / 1000
	web.JSON(w, http.StatusOK, api.Price{Cents: 500 + 100*extraKilos})
}
