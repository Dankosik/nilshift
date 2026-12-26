package notes

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"uuid"

	"example.com/backend/examples/notes/internal/api"
	"example.com/backend/examples/notes/internal/title"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
)

type server struct {
	notes         Notes
	maxBytes      int64
	reads, writes *web.ActorPolicy[Identity]
}

func positive(raw string) (int64, bool) {
	n, err := strconv.ParseInt(raw, 10, 64)
	return n, err == nil && n > 0 && strconv.FormatInt(n, 10) == raw
}

func (s *server) GetNote(w http.ResponseWriter, r *http.Request, raw api.NoteID) {
	who, ok := s.reads.RequireActor(w, r)
	if !ok || !web.NoBody(w, r) {
		return
	}
	id, ok := positive(raw)
	if !ok || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	note, err := s.notes.Get(r.Context(), who, id)
	if err != nil {
		Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Note{Title: note.Title, Revision: strconv.FormatInt(note.Revision, 10)})
}

func (s *server) RenameNote(w http.ResponseWriter, r *http.Request, raw api.NoteID, p api.RenameNoteParams) {
	id, ok := positive(raw)
	if !ok || r.URL.RawQuery != "" || hasPrecondition(r.Header) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.maxBytes,
		func(ctx context.Context, who Identity, key string, body api.RenameNoteJSONRequestBody) (EditResult, error) {
			expected, ok := positive(body.Expected)
			if !ok || expected == math.MaxInt64 || !title.Valid(body.Title) {
				return EditResult{}, web.StatusError(http.StatusBadRequest)
			}
			op, err := uuid.Parse(key)
			if err != nil {
				return EditResult{}, err
			}
			return s.notes.Rename(ctx, who, Edit{ID: id, Expected: expected, Title: body.Title, Op: op})
		},
		func(w http.ResponseWriter, result EditResult) {
			web.JSON(w, http.StatusOK, api.RenameReceipt{
				SavedRevision: strconv.FormatInt(result.Revision, 10), Href: "/v2/notes/" + raw, Replayed: !result.Changed,
			})
		})
}

func hasPrecondition(h http.Header) bool {
	for _, name := range []string{"If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "If-Range"} {
		if len(h.Values(name)) != 0 {
			return true
		}
	}
	return false
}

func Problem(_ context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrOutcomeUnknown):
		web.OutcomeUnknown(w)
	case errors.Is(err, ErrPermission):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, ErrVersionConflict):
		web.VersionConflict(w)
	case errors.Is(err, ErrPayloadMismatch):
		web.IdempotencyPayloadMismatch(w)
	case errors.Is(err, ErrUnavailable):
		web.Problem(w, http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Error(w, err)
	}
}
