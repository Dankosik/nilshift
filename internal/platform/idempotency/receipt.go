// Package idempotency implements PostgreSQL receipt persistence, typed JSON
// receipt encoding, operation scoping, and outcome metrics for idempotent writes.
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

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

var (
	// ErrInProgress reports that a matching idempotent operation is currently executing.
	ErrInProgress = errors.New("matching operation in progress")
	// ErrMismatch reports that an idempotency key was reused with a different intent.
	ErrMismatch = errors.New("operation key reused for different intent")
	// ErrUnresolved reports that a conflicting or stored receipt could not be read, decoded, or verified against authoritative state.
	ErrUnresolved = errors.New("winning receipt unavailable")
)

// Scope uniquely identifies an idempotent write across tenant, principal,
// operation name, and caller-supplied idempotency key.
type Scope struct {
	// TenantID identifies the owning tenant or workspace.
	TenantID string
	// PrincipalID identifies the verified acting principal.
	PrincipalID string
	// Operation names the idempotent command (see ValidOperation).
	Operation string
	// Key is the caller-supplied idempotency key.
	Key string
}

// ValidForReceipt reports whether Operation is a valid operation name and
// TenantID, PrincipalID, and Key are canonical nonzero UUIDs required by app.request_receipt.
func (s Scope) ValidForReceipt() bool {
	return ValidOperation(s.Operation) &&
		strict.ValidUUID(s.TenantID) &&
		strict.ValidUUID(s.PrincipalID) &&
		strict.ValidUUID(s.Key)
}

// Ref returns a short, non-reversible hex correlation reference derived from
// SHA-256 of s, or the empty string if any field is empty or contains delimiters.
func (s Scope) Ref() string {
	for _, part := range [4]string{s.TenantID, s.PrincipalID, s.Operation, s.Key} {
		if part == "" || strings.ContainsAny(part, "|\x00\r\n") {
			return ""
		}
	}
	sum := sha256.Sum256([]byte("v1|" + s.TenantID + "|" + s.PrincipalID + "|" + s.Operation + "|" + s.Key))
	return hex.EncodeToString(sum[:8])
}

// Receipt holds the versioned intent and response payload stored in app.request_receipt.
type Receipt struct {
	// ComparisonVersion versions the encoded Intent schema used for replay comparison.
	ComparisonVersion int
	// Intent is the canonical JSON value capturing the original request intent.
	Intent jsontext.Value
	// ResponseVersion versions the encoded Response schema.
	ResponseVersion int
	// HTTPStatus is the 2xx status code recorded for the winning response.
	HTTPStatus int
	// Response is the JSON response body returned on the initial write and replays.
	Response jsontext.Value
}

// RowQuerier abstracts single-row PostgreSQL queries over *pgxpool.Pool,
// *pgxpool.Conn, *pgx.Conn, or pgx.Tx.
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func nilQuerier(db RowQuerier) bool {
	switch q := db.(type) {
	case nil:
		return true
	case *pgxpool.Pool:
		return q == nil
	case *pgxpool.Conn:
		return q == nil
	case *pgxpool.Tx:
		return q == nil
	case *pgx.Conn:
		return q == nil
	default:
		return false
	}
}

const lookupSQL = `SELECT comparison_version, intent, response_version, http_status, response
	FROM app.request_receipt
	WHERE tenant_id=$1 AND principal_id=$2 AND operation=$3 AND idempotency_key=$4`

// CheckLookupAccess verifies that pool can prepare and execute receipt lookups
// against app.request_receipt, returning postgres.ErrTarget when pool is nil.
func CheckLookupAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return postgres.ErrTarget
	}
	_, err := pool.Exec(ctx, lookupSQL+" LIMIT 0", nil, nil, nil, nil)
	return err
}

// Lookup fetches the stored Receipt for scope, returning postgres.ErrTarget
// when db is nil or a typed-nil pgx target, or pgx.ErrNoRows when no receipt exists.
func Lookup(ctx context.Context, db RowQuerier, scope Scope) (Receipt, error) {
	if nilQuerier(db) {
		return Receipt{}, postgres.ErrTarget
	}
	var saved Receipt
	err := db.QueryRow(
		ctx,
		lookupSQL,
		scope.TenantID,
		scope.PrincipalID,
		scope.Operation,
		scope.Key,
	).Scan(
		&saved.ComparisonVersion,
		(*[]byte)(&saved.Intent),
		&saved.ResponseVersion,
		&saved.HTTPStatus,
		(*[]byte)(&saved.Response),
	)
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

// CheckSaveSchema verifies via EXPLAIN that pool can insert into app.request_receipt
// with the expected columns and conflict target, returning postgres.ErrTarget
// when pool is nil.
func CheckSaveSchema(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return postgres.ErrTarget
	}
	_, err := pool.Exec(ctx, "EXPLAIN "+saveSQL, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	return err
}

// SaveResult reports the outcome of electing a winner via SaveTx.
type SaveResult struct {
	// Receipt is candidate when Inserted is true, or the winning receipt read on conflict.
	Receipt Receipt
	// Inserted is true when this transaction won the unique key and inserted candidate.
	Inserted bool
	// AcceptedAt is PostgreSQL's clock_timestamp() returned by INSERT when Inserted is true.
	AcceptedAt time.Time
}

// SaveTx attempts to insert candidate for scope using ON CONFLICT DO NOTHING
// RETURNING accepted_at, returning postgres.ErrTarget when tx is nil or a
// typed-nil pgx target. When this transaction wins, SaveResult.Inserted is true
// and AcceptedAt holds the database insertion timestamp. On conflict, SaveTx
// reads the winning receipt inside tx and returns ErrUnresolved if no committed
// row is visible.
func SaveTx(ctx context.Context, tx pgx.Tx, scope Scope, candidate Receipt) (SaveResult, error) {
	if nilQuerier(tx) {
		return SaveResult{}, postgres.ErrTarget
	}
	var acceptedAt time.Time
	err := tx.QueryRow(
		ctx,
		saveSQL,
		scope.TenantID,
		scope.PrincipalID,
		scope.Operation,
		scope.Key,
		candidate.ComparisonVersion,
		candidate.Intent,
		candidate.ResponseVersion,
		candidate.HTTPStatus,
		candidate.Response,
	).Scan(&acceptedAt)
	if err == nil {
		return SaveResult{
			Receipt:    candidate,
			Inserted:   true,
			AcceptedAt: acceptedAt,
		}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return SaveResult{}, err
	}
	saved, err := Lookup(ctx, tx, scope)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return SaveResult{}, ErrUnresolved
		}
		return SaveResult{}, err
	}
	return SaveResult{Receipt: saved}, nil
}
