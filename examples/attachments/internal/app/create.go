package app

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/examples/attachments/internal/objectkey"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

const (
	comparisonV1 = 1
	responseV1   = 1
)

type intent struct {
	Ticket string            `json:"ticketId"`
	File   api.UploadRequest `json:"file"`
}

func (s *server) CreateUpload(w http.ResponseWriter, r *http.Request, ticket api.Identifier, p api.CreateUploadParams) {
	caller, key, ok := httpcommand.Begin(s.writes, w, r, p.IdempotencyKey)
	if !ok {
		return
	}
	if !strict.ValidUUID(ticket) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	a, err := s.ticketAuthor(ctx, caller, ticket)
	if err != nil {
		problem(ctx, w, err)
		return
	}
	req := intent{Ticket: ticket}
	if !web.Decode(w, r, min(s.maxBytes, 4096), &req.File) {
		return
	}
	created, err := s.create(ctx, caller, a, key, req)
	if err != nil {
		problem(ctx, w, err)
		return
	}
	w.Header().Set("Location", uploadStatusPathV1(created.UploadID))
	web.JSON(w, http.StatusCreated, created)
}

func uploadStatusPathV1(id string) string {
	return "/v1/uploads/" + id
}

func uploadContentPathV1(id string) string {
	return uploadStatusPathV1(id) + "/content"
}

func validateUploadMetadata(file api.UploadRequest) ([]byte, error) {
	sum, err := base64.StdEncoding.Strict().DecodeString(file.Sha256)
	if err != nil || len(sum) != sha256.Size || len(file.Sha256) != base64.StdEncoding.EncodedLen(sha256.Size) ||
		file.Size <= 0 || strings.TrimSpace(file.Filename) == "" || utf8.RuneCountInString(file.Filename) > 255 || !strict.CleanText(file.Filename) {
		return nil, web.StatusError(http.StatusBadRequest)
	}
	return sum, nil
}

func (s *server) create(parent context.Context, caller identity.Access, a author, key string, req intent) (api.Created, error) {
	sum, err := validateUploadMetadata(req.File)
	if err != nil {
		return api.Created{}, err
	}
	created, _, err := command.Run(parent, s.db, command.Op[api.Created]{
		Scope:   idempotency.Scope{TenantID: a.tenant, PrincipalID: a.account, Operation: "uploads.create", Key: key},
		Timeout: writeTimeout, LogMessage: "create upload", Denied: hidden,
		CheckBeforeLookup: func() error {
			if !strict.ValidUUID(a.tenant) || !strict.ValidUUID(a.account) {
				return hidden
			}
			return nil
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (api.Created, idempotency.Receipt, error) {
			var now time.Time
			err := tx.QueryRow(ctx, `SELECT clock_timestamp()`+authorJoin+authorWhere+`
 AND m.ticket_id=$3 AND a.tenant_id=$4 AND a.account_id=$5 FOR SHARE OF a,m`,
				caller.Issuer, caller.Subject, req.Ticket, a.tenant, a.account).Scan(&now)
			if err != nil {
				return api.Created{}, idempotency.Receipt{}, conceal(err)
			}
			id := uuid.New().String()
			result := api.Created{UploadID: id, ExpiresAt: now.UTC().Add(s.lifetime), UploadPath: uploadContentPathV1(id)}
			receipt, err := req.receipt(result)
			return result, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, created api.Created) error {
			if !s.acceptUploads {
				return web.StatusError(http.StatusServiceUnavailable)
			}
			if req.File.Size > s.maxBytes {
				return web.StatusError(http.StatusRequestEntityTooLarge)
			}
			objectKey := objectkey.Prefix + a.tenant + "/" + uuid.New().String()
			_, err := tx.Exec(ctx, `INSERT INTO app.attachment_upload
 (tenant_id,upload_id,ticket_id,created_by,object_key,expected_size,expected_sha256,display_name,created_at,expires_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, a.tenant, created.UploadID, req.Ticket, a.account, objectKey, req.File.Size, sum,
				req.File.Filename, created.ExpiresAt.Add(-s.lifetime), created.ExpiresAt)
			return err
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (api.Created, error) {
			return req.replay(ctx, db, caller, saved)
		},
	})
	return created, err
}

func (req intent) receipt(result api.Created) (idempotency.Receipt, error) {
	input, err := json.Marshal(req)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	response, err := json.Marshal(result)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: comparisonV1, Intent: input,
		ResponseVersion: responseV1, HTTPStatus: http.StatusCreated, Response: response,
	}, nil
}

func (req intent) replay(ctx context.Context, db idempotency.RowQuerier, caller identity.Access, saved idempotency.Receipt) (api.Created, error) {
	var result api.Created
	if saved.ResponseVersion != responseV1 || saved.HTTPStatus != http.StatusCreated ||
		json.Unmarshal(saved.Response, &result, json.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(result.UploadID) ||
		result.ExpiresAt.IsZero() || result.UploadPath != uploadContentPathV1(result.UploadID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if _, err := status(ctx, db, caller, result.UploadID); err != nil {
		return api.Created{}, err
	}
	_, err := saved.Match(func(version int, data jsontext.Value) (bool, error) {
		var original intent
		if version != comparisonV1 || json.Unmarshal(data, &original, json.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(original.Ticket) {
			return false, idempotency.ErrUnresolved
		}
		if _, err := validateUploadMetadata(original.File); err != nil {
			return false, idempotency.ErrUnresolved
		}
		return req == original, nil
	})
	return result, err
}
