package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrInProgress = errors.New("matching operation in progress")
	ErrMismatch   = errors.New("operation key reused for different intent")
	ErrUnresolved = errors.New("winning receipt unavailable")
)

type Scope struct {
	TenantID, PrincipalID, Operation, Key string
}

func (s Scope) ValidForReceipt() bool {
	return ValidOperation(s.Operation) && strict.ValidUUID(s.TenantID) &&
		strict.ValidUUID(s.PrincipalID) && strict.ValidUUID(s.Key)
}

func (s Scope) Ref() string {
	for _, part := range []string{s.TenantID, s.PrincipalID, s.Operation, s.Key} {
		if part == "" || strings.ContainsAny(part, "|\x00\r\n") {
			return ""
		}
	}
	sum := sha256.Sum256([]byte("v1|" + s.TenantID + "|" + s.PrincipalID + "|" + s.Operation + "|" + s.Key))
	return hex.EncodeToString(sum[:8])
}

type Receipt struct {
	ComparisonVersion int
	Intent            jsontext.Value
	ResponseVersion   int
	HTTPStatus        int
	Response          jsontext.Value
}

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const lookupSQL = `SELECT comparison_version, intent, response_version, http_status, response
	FROM app.request_receipt
	WHERE tenant_id=$1 AND principal_id=$2 AND operation=$3 AND idempotency_key=$4`

func CheckLookupAccess(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, lookupSQL+" LIMIT 0", nil, nil, nil, nil)
	return err
}

func Lookup(ctx context.Context, db RowQuerier, scope Scope) (Receipt, error) {
	var saved Receipt
	err := db.QueryRow(ctx, lookupSQL, scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key).
		Scan(&saved.ComparisonVersion, (*[]byte)(&saved.Intent), &saved.ResponseVersion, &saved.HTTPStatus, (*[]byte)(&saved.Response))
	if err != nil {
		return Receipt{}, err
	}
	return saved, nil
}

const saveSQL = `INSERT INTO app.request_receipt
		(tenant_id, principal_id, operation, idempotency_key, comparison_version,
		 intent, response_version, http_status, response)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (tenant_id, principal_id, operation, idempotency_key) DO NOTHING
		RETURNING accepted_at`

func CheckSaveSchema(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, "EXPLAIN "+saveSQL, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	return err
}

type SaveResult struct {
	Receipt    Receipt
	Inserted   bool
	AcceptedAt time.Time
}

func SaveTx(ctx context.Context, tx pgx.Tx, scope Scope, candidate Receipt) (SaveResult, error) {
	var acceptedAt time.Time
	err := tx.QueryRow(ctx, saveSQL,
		scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key, candidate.ComparisonVersion,
		candidate.Intent, candidate.ResponseVersion, candidate.HTTPStatus, candidate.Response).Scan(&acceptedAt)
	if err == nil {
		return SaveResult{Receipt: candidate, Inserted: true, AcceptedAt: acceptedAt}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return SaveResult{}, err
	}
	saved, err := Lookup(ctx, tx, scope)
	if errors.Is(err, pgx.ErrNoRows) {
		return SaveResult{}, ErrUnresolved
	}
	return SaveResult{Receipt: saved}, err
}
