package svc

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const ReassignScope = "tickets.reassign"

var (
	ErrVersionConflict   = errors.New("ticket revision changed")
	ErrUnassigned        = errors.New("ticket has no assignee")
	ErrAssigneeUnchanged = errors.New("assignee unchanged")
)

type Intermediary struct {
	Peer, ClientID string
}

type Reassignment struct {
	TicketID         int64  `json:"ticketId,string"`
	AssigneeID       string `json:"assigneeId"`
	ExpectedRevision int64  `json:"expectedRevision,string"`
}

type Change struct {
	TicketID   int64  `json:"ticketId,string"`
	AssigneeID string `json:"assigneeId"`
	Revision   int64  `json:"revision,string"`
}

func (r Reassignment) valid() bool {
	return r.TicketID > 0 && strict.ValidUUID(r.AssigneeID) && r.ExpectedRevision > 0 && r.ExpectedRevision < math.MaxInt64
}

func (r Reassignment) decision() Change {
	return Change{TicketID: r.TicketID, AssigneeID: r.AssigneeID, Revision: r.ExpectedRevision + 1}
}

func (s Service) Reassign(ctx context.Context, actor Actor, key string, req Reassignment, via *Intermediary) (Change, idempotency.Outcome, error) {
	return command.Run(ctx, s.db(), command.Op[Change]{
		Scope:       idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.UserID, Operation: "tickets.reassign", Key: key},
		Timeout:     2 * time.Second,
		LogMessage:  "ticket reassignment",
		Denied:      ErrForbidden,
		TimedOut:    ErrDependencyTimeout,
		Unavailable: ErrDependencyUnavailable,
		CheckBeforeLookup: func() error {
			if !strict.ValidUUID(actor.TenantID) || !strict.ValidUUID(actor.UserID) ||
				via != nil && (strings.TrimSpace(via.Peer) == "" || strings.TrimSpace(via.ClientID) == "") {
				return ErrForbidden
			}
			if !strict.ValidUUID(key) || !req.valid() {
				return ErrInvalid
			}
			return nil
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (Change, idempotency.Receipt, error) {
			change := req.decision()
			receipt, err := encodeReceipt(req, change, http.StatusOK)
			return change, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, change Change) error {
			return req.apply(ctx, tx, actor, via, change)
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (Change, error) {
			return req.replay(ctx, db, actor, saved)
		},
	})
}

func (r Reassignment) apply(ctx context.Context, tx pgx.Tx, actor Actor, via *Intermediary, change Change) error {
	var allowed bool
	err := tx.QueryRow(ctx, `SELECT active AND can_reassign FROM app.ticket_members
		WHERE tenant_id=$1 AND user_id=$2 FOR SHARE`, actor.TenantID, actor.UserID).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !allowed {
		return ErrForbidden
	}
	if err != nil {
		return err
	}
	var current *string
	var revision int64
	err = tx.QueryRow(ctx, `SELECT assignee_id,revision FROM app.tickets
		WHERE tenant_id=$1 AND ticket_id=$2 FOR UPDATE`, actor.TenantID, r.TicketID).Scan(&current, &revision)
	if err != nil {
		return err
	}
	switch {
	case revision != r.ExpectedRevision:
		return ErrVersionConflict
	case current == nil:
		return ErrUnassigned
	case *current == r.AssigneeID:
		return ErrAssigneeUnchanged
	}
	err = tx.QueryRow(ctx, `SELECT active FROM app.ticket_members
		WHERE tenant_id=$1 AND user_id=$2 FOR SHARE`, actor.TenantID, r.AssigneeID).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !allowed {
		return ErrForbidden
	}
	if err != nil {
		return err
	}
	var previous string
	var applied Change
	err = tx.QueryRow(ctx, `UPDATE app.tickets SET assignee_id=$3, revision=revision+1
		WHERE tenant_id=$1 AND ticket_id=$2
		RETURNING old.assignee_id,new.ticket_id,new.assignee_id,new.revision`, actor.TenantID, r.TicketID, r.AssigneeID).
		Scan(&previous, &applied.TicketID, &applied.AssigneeID, &applied.Revision)
	if err != nil {
		return err
	}
	if applied != change || previous != *current {
		return postgres.ErrTarget
	}
	var peer, clientID *string
	if via != nil {
		peer, clientID = &via.Peer, &via.ClientID
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.ticket_assignment_change
		(tenant_id,ticket_id,revision,actor_id,previous_assignee_id,new_assignee_id,intermediary_peer,intermediary_client_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		actor.TenantID, applied.TicketID, applied.Revision, actor.UserID, previous, applied.AssigneeID, peer, clientID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return nil
}

func (r Reassignment) replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt) (Change, error) {
	var original Reassignment
	var change Change
	if saved.ComparisonVersion != comparisonV1 || saved.ResponseVersion != responseV1 || saved.HTTPStatus != http.StatusOK ||
		json.Unmarshal(saved.Intent, &original, json.RejectUnknownMembers(true)) != nil || !original.valid() ||
		json.Unmarshal(saved.Response, &change, json.RejectUnknownMembers(true)) != nil || change != original.decision() {
		return Change{}, idempotency.ErrUnresolved
	}
	var visible, recorded bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS (SELECT FROM app.tickets WHERE tenant_id=$1 AND ticket_id=$3)
		AND EXISTS (SELECT FROM app.tickets WHERE tenant_id=$1 AND ticket_id=$4),
		EXISTS (SELECT FROM app.ticket_assignment_change
			WHERE tenant_id=$1 AND actor_id=$2 AND ticket_id=$3 AND revision=$5 AND new_assignee_id=$6)
		FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2 AND active AND can_reassign`,
		actor.TenantID, actor.UserID, change.TicketID, r.TicketID, change.Revision, change.AssigneeID).Scan(&visible, &recorded)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Change{}, ErrForbidden
	case err != nil:
		return Change{}, err
	case !visible:
		return Change{}, ErrNotFound
	case !recorded:
		return Change{}, idempotency.ErrUnresolved
	case original != r:
		return Change{}, idempotency.ErrMismatch
	}
	return change, nil
}
