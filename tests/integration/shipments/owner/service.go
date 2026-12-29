package owner

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegatedrpc"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/pgrpc"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/shipments/gen/shipmentsv1"
)

func Options() delegatedrpc.Options {
	return delegatedrpc.Options{
		Name: "shipments", Writes: postgres.DefaultWriteBudget(),
		Preflight: command.CheckSchema,
		Scopes: map[string][]string{
			shipmentsv1.ShipmentService_CreateShipment_FullMethodName: {"shipments.read", "shipments.write"},
			shipmentsv1.ShipmentService_GetShipment_FullMethodName:    {"shipments.read"},
		},
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "shipments-portal", CheckHealth: true,
				Methods: []string{
					shipmentsv1.ShipmentService_CreateShipment_FullMethodName,
					shipmentsv1.ShipmentService_GetShipment_FullMethodName,
				},
			},
		},
	}
}

func Check(ctx context.Context, pool *pgxpool.Pool) error {
	if err := postgres.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.dispatchers','SELECT')
		AND has_column_privilege('app.dispatchers','lock_anchor','UPDATE')
		AND has_table_privilege('app.shipments','SELECT')
		AND has_table_privilege('app.shipments','INSERT')`); err != nil {
		return err
	}
	return command.CheckAccess(ctx, pool)
}

type Server struct {
	shipmentsv1.UnimplementedShipmentServiceServer
	Pool *pgxpool.Pool
}

func Register(g *grpc.Server, pool *pgxpool.Pool) {
	shipmentsv1.RegisterShipmentServiceServer(g, &Server{Pool: pool})
}

var errDenied = errors.New("inactive dispatcher")

const (
	activeDispatcher = `FROM app.dispatchers WHERE issuer=$1 AND subject=$2 AND active`
	sameDispatcher   = activeDispatcher + ` AND id=$3`
)

func dispatcher(ctx context.Context, pool *pgxpool.Pool, access identity.Access) (string, error) {
	if !access.HasScope("shipments.read") {
		return "", errDenied
	}
	var id string
	err := pool.QueryRow(ctx, "SELECT id "+activeDispatcher,
		access.Issuer, access.Subject).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", errDenied
	}
	return id, err
}

type Shipment struct {
	ID, Description string
}

func List(ctx context.Context, pool *pgxpool.Pool, access identity.Access) ([]Shipment, error) {
	user, err := dispatcher(ctx, pool, access)
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, "SELECT id,description FROM app.shipments WHERE dispatcher=$1 ORDER BY id", user)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Shipment])
}

var create = command.JSON[string, string]{
	Operation:   "shipments.create",
	Equal:       command.EqualValues[string],
	Format:      idempotency.JSON[string, string]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 201},
	Observation: command.Observation{Denied: []error{errDenied}},
}

func Create(ctx context.Context, pool *pgxpool.Pool, access identity.Access, key, description string) (string, error) {
	if !access.HasScope("shipments.write") {
		return "", errDenied
	}
	user, err := dispatcher(ctx, pool, access)
	if err != nil {
		return "", err
	}
	if description == "" || !strict.ValidUUID(key) {
		return "", command.ErrInvalid
	}
	scope := idempotency.Scope{TenantID: "019a0000-0000-7000-8000-000000000101", PrincipalID: user, Key: key}
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool})
	apply := func(ctx context.Context, tx pgx.Tx, id string) error {
		tag, err := tx.Exec(ctx, `INSERT INTO app.shipments(id,dispatcher,description)
			SELECT $4,id,$5 `+sameDispatcher+` FOR SHARE`, access.Issuer, access.Subject, user, id, description)
		if err == nil && tag.RowsAffected() != 1 {
			return errDenied
		}
		return err
	}
	replay := func(ctx context.Context, q idempotency.RowQuerier, original, id string) error {
		if !strict.ValidUUID(id) || original == "" {
			return idempotency.ErrUnresolved
		}
		var matches bool
		err := q.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.shipments WHERE id=$4 AND dispatcher=$3 AND description=$5) `+
			sameDispatcher, access.Issuer, access.Subject, user, id, original).Scan(&matches)
		if errors.Is(err, pgx.ErrNoRows) {
			return errDenied
		}
		if err == nil && !matches {
			return idempotency.ErrUnresolved
		}
		return err
	}
	id, _, err := create.Run(ctx, db, scope, description, uuid.New().String(), apply, replay)
	return id, err
}

func (s *Server) CreateShipment(ctx context.Context, req *shipmentsv1.CreateShipmentRequest) (*shipmentsv1.CreateShipmentResponse, error) {
	caller, _ := delegation.Caller(ctx)
	id, err := Create(ctx, s.Pool, caller.Access, req.GetRequestKey(), req.GetDescription())
	switch {
	case command.IsOutcomeUnknown(err):
		return nil, pgrpc.OutcomeUnknown()
	case errors.Is(err, errDenied):
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, command.ErrInvalid):
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	case errors.Is(err, idempotency.ErrMismatch):
		return nil, status.Error(codes.FailedPrecondition, "mismatch")
	case err != nil:
		return nil, pgrpc.Errors{}.TransactionError(ctx, err)
	}
	return &shipmentsv1.CreateShipmentResponse{Id: id}, nil
}

func (s *Server) GetShipment(ctx context.Context, req *shipmentsv1.GetShipmentRequest) (*shipmentsv1.GetShipmentResponse, error) {
	caller, _ := delegation.Caller(ctx)
	user, err := dispatcher(ctx, s.Pool, caller.Access)
	if errors.Is(err, errDenied) {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err != nil {
		return nil, pgrpc.Errors{}.ReadError(ctx, err)
	}
	if !strict.ValidUUID(req.GetId()) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	var description string
	err = s.Pool.QueryRow(ctx, "SELECT description FROM app.shipments WHERE id=$1 AND dispatcher=$2", req.GetId(), user).Scan(&description)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "not_found")
	}
	if err != nil {
		return nil, pgrpc.Errors{}.ReadError(ctx, err)
	}
	return &shipmentsv1.GetShipmentResponse{Id: req.GetId(), Description: description}, nil
}
