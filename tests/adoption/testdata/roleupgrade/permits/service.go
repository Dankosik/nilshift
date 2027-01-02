package permits

import (
	"context"
	"errors"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.org/rolehandoff/internal/platform/idempotency"
	"example.org/rolehandoff/internal/platform/idempotency/command"
	"example.org/rolehandoff/internal/platform/jobs/enqueue"
	"example.org/rolehandoff/internal/platform/postgres"
	"example.org/rolehandoff/internal/platform/service/strict"
)

type Actor struct {
	TenantID  string `json:"tenant_id"`
	AccountID string `json:"account_id"`
}

type IssueInput struct {
	Code string `json:"code"`
}

type Decision struct {
	PermitID string `json:"permit_id"`
}

type Service struct {
	DB       postgres.Operation
	inserter *river.Client[pgx.Tx]
}

var issueCommand = command.JSON[IssueInput, Decision]{
	Operation: "permits.issue",
	Format: idempotency.JSON[IssueInput, Decision]{
		ComparisonVersion: 1,
		ResponseVersion:   1,
		HTTPStatus:        http.StatusCreated,
	},
	Equal: command.EqualValues[IssueInput],
}

func Open(ctx context.Context, pool *pgxpool.Pool) (Service, postgres.Checks, error) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return Service{}, postgres.Checks{}, err
	}
	obs := postgres.Observer{Pool: pool, Message: "permits_database"}
	checks := command.WithReceipts(obs, postgres.Checks{
		Schema: func(ctx context.Context) error {
			return postgres.CheckInsertColumns(ctx, pool, "app.permit",
				"tenant_id", "id", "author_id", "request_key", "code", "accepted_at")
		},
		Access: func(ctx context.Context) error {
			if err := (postgres.TableAccess{Table: "app.permit", Select: true, Insert: true}).CheckAccess(ctx, pool); err != nil {
				return err
			}
			for _, table := range accessTables() {
				if err := table.CheckAccess(ctx, pool); err != nil {
					return err
				}
			}
			return postgres.CheckWriteAccess(ctx, pool, enqueue.InsertAccess)
		},
	})
	if err := checks.Startup(ctx); err != nil {
		return Service{}, postgres.Checks{}, err
	}
	return Service{
		DB:       postgres.DefaultWriteBudget().Operation(obs),
		inserter: inserter,
	}, checks, nil
}

func (s Service) Issue(ctx context.Context, actor Actor, key string, input IssueInput) (command.Result[Decision], error) {
	if !strict.CleanTrimmed(input.Code) {
		return command.Result[Decision]{}, command.ErrInvalid
	}
	return issueCommand.Do(ctx, s.DB, command.Attempt[IssueInput, Decision]{
		TenantID:    actor.TenantID,
		PrincipalID: actor.AccountID,
		Key:         key,
		Intent:      input,
		Candidate:   Decision{PermitID: uuid.NewV7().String()},
		ApplyTx: func(ctx context.Context, tx pgx.Tx, in IssueInput, candidate Decision, acceptedAt time.Time) error {
			if err := tx.QueryRow(ctx, issuerGrantSQL+" FOR SHARE", actor.TenantID, actor.AccountID).Scan(); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return command.ErrDenied
				}
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO app.permit (tenant_id, id, author_id, request_key, code, accepted_at)
				VALUES ($1, $2, $3, $4, $5, $6)`,
				actor.TenantID, candidate.PermitID, actor.AccountID, key, in.Code, acceptedAt); err != nil {
				return err
			}
			_, err := s.inserter.InsertTx(ctx, tx, FulfillPermitArgs{
				TenantID: actor.TenantID,
				PermitID: candidate.PermitID,
				Code:     in.Code,
			}, nil)
			return command.Required(err)
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, saved Decision) (IssueInput, error) {
			if !strict.ValidUUID(saved.PermitID) {
				return IssueInput{}, idempotency.ErrUnresolved
			}
			if err := q.QueryRow(ctx, replayGrantSQL, actor.TenantID, actor.AccountID).Scan(); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return IssueInput{}, command.ErrDenied
				}
				return IssueInput{}, err
			}
			var code string
			err := q.QueryRow(ctx, `SELECT code FROM app.permit
				WHERE tenant_id = $1 AND id = $2 AND author_id = $3 AND request_key = $4`,
				actor.TenantID, saved.PermitID, actor.AccountID, key).Scan(&code)
			if errors.Is(err, pgx.ErrNoRows) {
				return IssueInput{}, idempotency.ErrUnresolved
			}
			if err != nil {
				return IssueInput{}, err
			}
			return IssueInput{Code: code}, nil
		},
	})
}
