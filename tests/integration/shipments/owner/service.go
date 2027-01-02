package owner

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegatedrpc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/pgrpc"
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

func Mount(pool *pgxpool.Pool, _ *proc.Scope) (func(*grpc.Server), error) {
	handler := &Server{Pool: pool}
	return func(g *grpc.Server) {
		shipmentsv1.RegisterShipmentServiceServer(g, handler)
	}, nil
}

const (
	activeDispatcher = `FROM app.dispatchers WHERE issuer=$1 AND subject=$2 AND active`
	sameDispatcher   = activeDispatcher + ` AND id=$3`
)

func dispatcher(ctx context.Context, pool *pgxpool.Pool, access identity.Access) (string, error) {
	if !access.HasScope("shipments.read") {
		return "", command.ErrDenied
	}
	var id string
	err := pool.QueryRow(ctx, "SELECT id "+activeDispatcher,
		access.Issuer, access.Subject).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", command.ErrDenied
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
	Operation: "shipments.create",
	Equal:     command.EqualValues[string],
	Format:    idempotency.JSON[string, string]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 201},
}

func Create(ctx context.Context, pool *pgxpool.Pool, access identity.Access, key, description string) (string, error) {
	if !access.HasScope("shipments.write") {
		return "", command.ErrDenied
	}
	user, err := dispatcher(ctx, pool, access)
	if err != nil {
		return "", err
	}
	if description == "" || !strict.ValidUUID(key) {
		return "", command.ErrInvalid
	}
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool})
	apply := func(ctx context.Context, tx pgx.Tx, intent, id string, _ time.Time) error {
		tag, err := tx.Exec(ctx, `INSERT INTO app.shipments(id,dispatcher,description)
			SELECT $4,id,$5 `+sameDispatcher+` FOR SHARE`, access.Issuer, access.Subject, user, id, intent)
		if err == nil && tag.RowsAffected() != 1 {
			return command.ErrDenied
		}
		return err
	}
	load := func(ctx context.Context, q idempotency.RowQuerier, id string) (string, error) {
		if !strict.ValidUUID(id) {
			return "", idempotency.ErrUnresolved
		}
		var original *string
		err := q.QueryRow(ctx, `SELECT (SELECT description FROM app.shipments WHERE id=$4 AND dispatcher=$3) `+
			sameDispatcher, access.Issuer, access.Subject, user, id).Scan(&original)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", command.ErrDenied
		}
		if err != nil {
			return "", err
		}
		if original == nil || *original == "" {
			return "", idempotency.ErrUnresolved
		}
		return *original, nil
	}
	result, err := create.Do(ctx, db, command.Attempt[string, string]{
		TenantID: "019a0000-0000-7000-8000-000000000101", PrincipalID: user, Key: key,
		Intent: description, Candidate: uuid.New().String(), ApplyTx: apply, LoadAuthorizedIntent: load,
	})
	if err != nil {
		return "", err
	}
	return result.Body(), nil
}

func (s *Server) CreateShipment(ctx context.Context, req *shipmentsv1.CreateShipmentRequest) (*shipmentsv1.CreateShipmentResponse, error) {
	caller, _ := delegation.Caller(ctx)
	id, err := Create(ctx, s.Pool, caller.Access, req.GetRequestKey(), req.GetDescription())
	if err != nil {
		return nil, pgrpc.Errors{}.TransactionError(ctx, err, func(cause error) error {
			switch {
			case errors.Is(cause, command.ErrDenied):
				return status.Error(codes.PermissionDenied, "forbidden")
			case errors.Is(cause, command.ErrInvalid):
				return status.Error(codes.InvalidArgument, "invalid_request")
			case errors.Is(cause, idempotency.ErrMismatch):
				return status.Error(codes.FailedPrecondition, "mismatch")
			}
			return nil
		})
	}
	return &shipmentsv1.CreateShipmentResponse{Id: id}, nil
}

func (s *Server) GetShipment(ctx context.Context, req *shipmentsv1.GetShipmentRequest) (*shipmentsv1.GetShipmentResponse, error) {
	caller, _ := delegation.Caller(ctx)
	user, err := dispatcher(ctx, s.Pool, caller.Access)
	if errors.Is(err, command.ErrDenied) {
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
