package portal

import (
	"context"
	"net/http"
	"time"

	"example.com/backend/internal/platform/bearerhttp"
	delegatedportal "example.com/backend/internal/platform/delegation/portal"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/shipments/gen/shipmentsv1"
	"example.com/backend/tests/integration/shipments/internal/api"
)

func Run(ctx context.Context, c bearerhttp.Config, exchange delegatedportal.ExchangeConfig, endpoint delegatedportal.Endpoint) error {
	return delegatedportal.Portal[shipmentsv1.ShipmentServiceClient]{
		ServiceName: "shipments-portal", StartupTimeout: 5 * time.Second, Writes: budget.DefaultWrite(),
		NewClient: shipmentsv1.NewShipmentServiceClient, Routes: routes,
	}.Run(ctx, c, exchange, endpoint)
}

type server struct {
	target        *unary.Target[shipmentsv1.ShipmentServiceClient]
	reads, writes *web.ActorPolicy[[]string]
	maxBytes      int64
}

func routes(target *unary.Target[shipmentsv1.ShipmentServiceClient], maxBytes int64) (func(web.RegisterRoute), map[string]web.RoutePolicy) {
	s := server{
		target: target, maxBytes: min(maxBytes, 4096),
		reads: unary.Policy("shipments.read"),
		writes: unary.Rejections{
			FailedPrecondition: web.IdempotencyPayloadMismatch,
		}.Policy("shipments.read", "shipments.write"),
	}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	return routes.Register, map[string]web.RoutePolicy{
		api.OperationCreateShipment: s.writes.Route(),
		api.OperationGetShipment:    s.reads.Route(),
	}
}

func (s *server) CreateShipment(w http.ResponseWriter, r *http.Request, p api.CreateShipmentParams) {
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.maxBytes, s.create, writeCreated)
}

func (s *server) create(ctx context.Context, scopes []string, key string, req api.CreateShipmentJSONRequestBody) (*shipmentsv1.CreateShipmentResponse, error) {
	if req.Description == "" {
		return nil, web.StatusError(http.StatusBadRequest)
	}
	return unary.Write(ctx, s.target, scopes, shipmentsv1.ShipmentServiceClient.CreateShipment,
		&shipmentsv1.CreateShipmentRequest{RequestKey: key, Description: req.Description},
		func(reply *shipmentsv1.CreateShipmentResponse) bool { return strict.ValidUUID(reply.GetId()) })
}

func writeCreated(w http.ResponseWriter, reply *shipmentsv1.CreateShipmentResponse) {
	w.Header().Set("Location", "/v1/shipments/"+reply.GetId())
	web.JSON(w, http.StatusCreated, api.Created{ID: reply.GetId()})
}

func (s *server) GetShipment(w http.ResponseWriter, r *http.Request, id string) {
	scopes, ok := s.reads.RequireActor(w, r)
	if !ok || !web.RequirePathOnly(w, r) {
		return
	}

	if !strict.ValidUUID(id) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	reply, err := unary.Read(r.Context(), s.target, scopes, shipmentsv1.ShipmentServiceClient.GetShipment,
		&shipmentsv1.GetShipmentRequest{Id: id},
		func(reply *shipmentsv1.GetShipmentResponse) bool {
			return reply.GetId() == id && reply.GetDescription() != ""
		})
	if err != nil {
		s.reads.Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Shipment{ID: reply.GetId(), Description: reply.GetDescription()})
}
