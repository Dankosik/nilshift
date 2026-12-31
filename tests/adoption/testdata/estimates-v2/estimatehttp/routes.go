package estimatehttp

import "example.com/backend/internal/platform/web"

func (s *server) routes(review web.Routes) []web.Routes {
	return []web.Routes{review, s.changes()}
}
