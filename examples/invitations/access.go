package invitations

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

const (
	eligible = `m.team_id=$1 AND m.active AND m.can_invite AND m.can_read_invitations`
	actorSQL = `SELECT m.account_id FROM app.team_members m JOIN app.invitation_accounts a USING(account_id)
 WHERE ` + eligible + ` AND a.issuer=$2 AND a.subject=$3`
)

const (
	lockSQL   = `SELECT 1 FROM app.team_members m WHERE ` + eligible + ` AND m.account_id=$2 FOR SHARE`
	replaySQL = `SELECT i.email FROM app.invitations i JOIN app.team_members m
 ON i.team_id=m.team_id AND i.created_by=m.account_id
 WHERE ` + eligible + ` AND m.account_id=$2 AND i.id=$3 AND NOT i.access_revoked`
)

type Subject struct {
	Issuer, Name string
}

type Member struct {
	service *Service
	account string
}

func (s *Service) Member(parent context.Context, subject Subject) (Member, error) {
	if subject.Issuer == "" || subject.Name == "" {
		return Member{}, command.ErrDenied
	}
	return s.db.Read(parent, "authorize", 450*time.Millisecond, func(ctx context.Context, conn *pgx.Conn) (Member, error) {
		var account string
		err := conn.QueryRow(ctx, actorSQL, s.team, subject.Issuer, subject.Name).Scan(&account)
		if errors.Is(err, pgx.ErrNoRows) {
			return Member{}, command.ErrDenied
		}
		return Member{service: s, account: account}, err
	})
}

func (s *Service) lockMember(ctx context.Context, tx pgx.Tx, account string) error {
	var one int
	err := tx.QueryRow(ctx, lockSQL, s.team, account).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return command.ErrDenied
	}
	return err
}

func Checks(pool *pgxpool.Pool) postgres.Checks {
	invitationsAccess := postgres.TableAccess{
		Table:         "app.invitations",
		SelectColumns: []string{"id", "team_id", "created_by", "access_revoked", "email"},
		InsertColumns: []string{"id", "team_id", "created_by", "email"},
	}
	return command.WithReceipts(observer(pool), postgres.Checks{
		Schema: func(ctx context.Context) error {
			if err := postgres.CheckInsertColumns(ctx, pool, invitationsAccess.Table, invitationsAccess.InsertColumns...); err != nil {
				return err
			}
			_, err := pool.Exec(ctx, `EXPLAIN INSERT INTO app.invitations(id,team_id,created_by,email) VALUES ($1,$2,$3,$4)`, nil, nil, nil, nil)
			return err
		},
		Access: func(ctx context.Context) error {
			for _, sql := range []string{actorSQL, replaySQL} {
				if _, err := pool.Exec(ctx, sql+" LIMIT 0", nil, nil, nil); err != nil {
					return err
				}
			}
			if _, err := pool.Exec(ctx, lockSQL+" LIMIT 0", nil, nil); err != nil {
				return err
			}
			return invitationsAccess.CheckAccess(ctx, pool)
		},
	})
}
