package portal

import (
	"context"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"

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
		ServiceName: "shipments-portal", StartupTimeout: 5 * time.Second, Scope: "shipments.read", Writes: budget.DefaultWrite(),
		NewClient: shipmentsv1.NewShipmentServiceClient, Mount: mount,
	}.Run(ctx, c, exchange, endpoint)
}

type server struct {
	target        *unary.Target[shipmentsv1.ShipmentServiceClient]
	reads, writes *web.ActorPolicy[[]string]
	maxBytes      int64
}

func mount(mux *http.ServeMux, target *unary.Target[shipmentsv1.ShipmentServiceClient], maxBytes int64) {
	s := server{target: target, maxBytes: min(maxBytes, 4096), reads: unary.Policy("shipments.read"), writes: unary.Policy("shipments.read", "shipments.write")}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{
		api.OperationCreateShipment: s.writes.Route(),
		api.OperationGetShipment:    s.reads.Route(),
	})
}

func (s *server) CreateShipment(w http.ResponseWriter, r *http.Request, p api.CreateShipmentParams) {
	scopes, key, ok := httpcommand.Begin(s.writes, w, r, p.IdempotencyKey)
	if !ok {
		return
	}
	var req api.CreateShipmentJSONRequestBody
	if !web.Decode(w, r, s.maxBytes, &req) {
		return
	}
	if req.Description == "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	reply, err := unary.Write(r.Context(), s.target, scopes, shipmentsv1.ShipmentServiceClient.CreateShipment, &shipmentsv1.CreateShipmentRequest{RequestKey: key, Description: req.Description})
	if err != nil {
		if unary.RPCStageCode(r.Context(), err) == codes.FailedPrecondition {
			web.IdempotencyPayloadMismatch(w)
			return
		}
		unary.WriteProblem(w, r, err)
		return
	}
	if !strict.ValidUUID(reply.GetId()) {
		web.OutcomeUnknown(w)
		return
	}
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
	reply, err := unary.Read(r.Context(), s.target, scopes, shipmentsv1.ShipmentServiceClient.GetShipment, &shipmentsv1.GetShipmentRequest{Id: id})
	if err != nil {
		unary.WriteProblem(w, r, err)
		return
	}
	if reply.GetId() != id || reply.GetDescription() == "" {
		web.Problem(w, http.StatusBadGateway)
		return
	}
	web.JSON(w, http.StatusOK, api.Shipment{ID: reply.GetId(), Description: reply.GetDescription()})
}
