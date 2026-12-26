package invitationsrpc

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

const maxPortalBytes = 4096

type PortalConfig struct {
	Server     service.Server
	TLS        web.TLS
	Profile    identity.Profile
	TargetName string
	Ready      func(context.Context) bool
}

func MountPortal(ctx context.Context, cfg PortalConfig, trust *identity.Trust, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) (*web.Server, error) {
	if exchanger == nil || client == nil || cfg.TargetName == "" || !exchanger.HasTarget(cfg.TargetName) {
		return nil, errors.New("invitations portal requires an exchanger with the target name and an RPC client")
	}
	if cfg.Server.TimeoutMillis <= (svc.WriteReserve + budget.CallerReserve).Milliseconds() {
		return nil, errors.New("invitations portal TimeoutMillis must leave time for a write")
	}
	auth, err := identity.Bearer(trust, cfg.Profile, string(svc.GetInvitation))
	if err != nil {
		return nil, err
	}
	limit := min(cfg.Server.MaxBytes, maxPortalBytes)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/invitations", createPortalHandler(limit, cfg.TargetName, exchanger, client))
	mux.HandleFunc("GET /v1/invitations/{id}", getPortalHandler(cfg.TargetName, exchanger, client))
	return web.NewWithAuth(
		ctx,
		cfg.Server,
		mux,
		auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithTLS(cfg.TLS),
		web.WithReady(cfg.Ready),
	)
}

func createPortalHandler(limit int64, target string, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) http.HandlerFunc {
	scopes := svc.CreateInvitation.RequiredScopes()
	slices.Sort(scopes)
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasAllScopes(scopes) {
			web.Problem(w, http.StatusForbidden)
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var req api.CreateInvitationRequest
		if !web.Decode(w, r, limit, &req) {
			return
		}
		if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := rpcclient.WithReserve(r.Context(), budget.CallerReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, scopes...)
		if err != nil {
			delegation.WriteExchangeProblem(w, r, err)
			return
		}
		var trailer metadata.MD
		reply, err := client.CreateInvitation(stageCtx, &invitationsv1.CreateInvitationRequest{
			IdempotencyKey: new(key),
			Email:          new(*req.Email),
		}, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
		if err != nil {
			exchanger.WriteRPCWriteProblem(w, r, err, creds, trailer)
			return
		}
		if !strict.ValidUUID(reply.GetId()) {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		w.Header().Set("Location", "/v1/invitations/"+reply.GetId())
		web.JSON(w, http.StatusCreated, api.Created{ID: reply.GetId()})
	}
}

func getPortalHandler(target string, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) http.HandlerFunc {
	scopes := svc.GetInvitation.RequiredScopes()
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasAllScopes(scopes) {
			web.Problem(w, http.StatusForbidden)
			return
		}
		if !web.NoBody(w, r) {
			return
		}
		id := r.PathValue("id")
		if !strict.ValidUUID(id) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := rpcclient.WithReserve(r.Context(), budget.CallerReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, scopes...)
		if err != nil {
			delegation.WriteExchangeProblem(w, r, err)
			return
		}
		var trailer metadata.MD
		reply, err := client.GetInvitation(stageCtx, &invitationsv1.GetInvitationRequest{
			Id: new(id),
		}, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
		if err != nil {
			exchanger.WriteRPCReadProblem(w, r, err, creds, trailer)
			return
		}
		if reply.GetId() != id || !strict.ValidBareEmail(reply.GetEmail()) {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		web.JSON(w, http.StatusOK, api.Invitation{ID: reply.GetId(), Email: reply.GetEmail()})
	}
}
