package command_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

func TestJSONCreateReplayAndGetWithoutPool(t *testing.T) {
	service := tickets{db: postgres.DefaultWriteBudget().Operation(postgres.Observer{})}
	member := verifiedMember{tenant: uuid.New().String(), account: uuid.New().String()}
	key := uuid.New().String()
	request := openTicket{Subject: "Missing shipment"}

	created, status, err := createAndGetWithinRetention(t.Context(), service, member, key, request)
	if !errors.Is(err, postgres.ErrTarget) || created != (command.Result[string]{}) || status != "" {
		t.Fatalf("unconfirmed ticket returned %+v, %q, %v", created, status, err)
	}
	if status, err := service.Get(t.Context(), member, uuid.New().String()); !errors.Is(err, postgres.ErrTarget) || status != "" {
		t.Fatalf("read without a pool returned %q, %v", status, err)
	}
}

func createAndGetWithinRetention(ctx context.Context, service tickets, member verifiedMember,
	key string, request openTicket,
) (command.Result[string], string, error) {
	created, err := service.Create(ctx, member, key, request)
	if errors.Is(err, postgres.ErrCommitUnknown) {
		unknown := err
		created, err = service.Create(ctx, member, key, request)
		if err != nil {
			err = errors.Join(unknown, err)
		}
	}
	if err != nil {
		return command.Result[string]{}, "", err
	}
	status, readErr := service.Get(ctx, member, created.Body())
	return created, status, readErr
}

type (
	tickets        struct{ db postgres.Operation }
	verifiedMember struct{ tenant, account string }
	openTicket     struct {
		Subject string `json:"subject"`
	}
)

var createTicket = command.JSON[openTicket, string]{
	Operation: "tickets.create",
	Format:    idempotency.JSON[openTicket, string]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
	Equal:     command.EqualValues[openTicket],
}

func (s tickets) Create(ctx context.Context, member verifiedMember, key string, request openTicket) (command.Result[string], error) {
	if request.Subject == "" {
		return command.Result[string]{}, command.ErrInvalid
	}
	return createTicket.Do(ctx, s.db, command.Attempt[openTicket, string]{
		TenantID: member.tenant, PrincipalID: member.account, Key: key,
		Intent: request, Candidate: uuid.New().String(),
		ApplyTx: func(ctx context.Context, tx pgx.Tx, input openTicket, id string, acceptedAt time.Time) error {
			tag, err := tx.Exec(ctx, `INSERT INTO app.ticket (tenant, author, request_key, id, subject, opened_at)
				SELECT tenant, account, $3, $4, $5, $6 FROM app.member
				WHERE tenant=$1 AND account=$2 AND can_create FOR SHARE`,
				member.tenant, member.account, key, id, input.Subject, acceptedAt)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return command.ErrDenied
			}
			return nil
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, savedID string) (openTicket, error) {
			if !strict.ValidUUID(savedID) {
				return openTicket{}, idempotency.ErrUnresolved
			}
			var subject *string
			err := q.QueryRow(ctx, `SELECT t.subject FROM app.member m LEFT JOIN app.ticket t
				ON t.tenant=m.tenant AND t.author=m.account AND t.request_key=$3 AND t.id=$4
				WHERE m.tenant=$1 AND m.account=$2 AND m.can_create`,
				member.tenant, member.account, key, savedID).Scan(&subject)
			if errors.Is(err, pgx.ErrNoRows) {
				return openTicket{}, command.ErrDenied
			}
			if err != nil {
				return openTicket{}, err
			}
			if subject == nil {
				return openTicket{}, idempotency.ErrUnresolved
			}
			return openTicket{Subject: *subject}, nil
		},
	})
}

func (s tickets) Get(parent context.Context, member verifiedMember, id string) (string, error) {
	return s.db.Read(parent, "get", 450*time.Millisecond, func(ctx context.Context, conn *pgx.Conn) (string, error) {
		var status string
		err := conn.QueryRow(ctx, `SELECT t.status FROM app.member m JOIN app.ticket t ON t.tenant=m.tenant
			WHERE m.tenant=$1 AND m.account=$2 AND m.can_read AND t.id=$3`,
			member.tenant, member.account, id).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", command.ErrDenied
		}
		return status, err
	})
}
