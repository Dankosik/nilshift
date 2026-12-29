package app

import (
	"net/http"

	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func requireRequestTarget(w http.ResponseWriter, r *http.Request, id api.Identifier) bool {
	if !strict.ValidUUID(id) || r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

func requireBodylessTarget(w http.ResponseWriter, r *http.Request, id api.Identifier) bool {
	return requireRequestTarget(w, r, id) && web.NoBody(w, r)
}
