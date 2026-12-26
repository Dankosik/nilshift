package notes

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

type Identity struct {
	Issuer, Subject string
}

type Member struct {
	SpaceID, Actor int64
}

const readableMember = `SELECT space_id, actor FROM app.space_member
	WHERE issuer = $1 AND subject = $2 AND can_read`

func (id Identity) LockEditor(ctx context.Context, tx pgx.Tx) (Member, error) {
	var member Member
	err := tx.QueryRow(ctx, readableMember+" AND can_edit FOR SHARE", id.Issuer, id.Subject).
		Scan(&member.SpaceID, &member.Actor)
	if errors.Is(err, pgx.ErrNoRows) {
		return Member{}, ErrPermission
	}
	if err != nil {
		return Member{}, err
	}
	return member, nil
}
