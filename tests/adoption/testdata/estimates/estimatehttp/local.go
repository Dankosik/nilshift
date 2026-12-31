package estimatehttp

import (
	"context"
	"net/http"
	"slices"

	"example.com/backend/estimates"
	"example.com/backend/internal/platform/web"
)

type (
	accessKey struct{}
	access    struct {
		actor  estimates.Employee
		scopes []string
	}
)

func authenticate(next http.Handler) http.Handler {
	const tenant = "11111111-1111-4111-8111-111111111111"
	employee := estimates.Employee{TenantID: tenant, ID: "22222222-2222-4222-8222-222222222222"}
	manager := estimates.Employee{TenantID: tenant, ID: "55555555-5555-4555-8555-555555555555"}
	local := map[string]access{
		"Bearer employee": {employee, []string{"estimates.get", "estimates.approve", "estimates.history"}},
		"Bearer history":  {employee, []string{"estimates.history"}},
		"Bearer viewer":   {employee, []string{"estimates.get"}},
		"Bearer manager":  {manager, []string{"estimates.get", "estimates.manage"}},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		grant, ok := local[r.Header.Get("Authorization")]
		if !ok || len(r.Header.Values("Authorization")) != 1 || len(r.Header.Values("Cookie")) != 0 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.ServeWithContext(context.WithValue(r.Context(), accessKey{}, grant), next, w, r)
	})
}

func checkScopes(ctx context.Context, required []string) error {
	grant, ok := ctx.Value(accessKey{}).(access)
	for _, scope := range required {
		if !ok || !slices.Contains(grant.scopes, scope) {
			return web.StatusError(http.StatusForbidden)
		}
	}
	return nil
}
