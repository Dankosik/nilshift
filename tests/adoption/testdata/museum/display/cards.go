package display

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/museum/display/internal/api"
	"example.org/museum/internal/catalog"
	"example.org/museum/internal/platform/pgapi"
	"example.org/museum/internal/platform/pgview"
	"example.org/museum/internal/platform/postgres"
	"example.org/museum/internal/platform/proc"
	"example.org/museum/internal/platform/service/configerr"
	"example.org/museum/internal/platform/service/strict"
	"example.org/museum/internal/platform/sharedread"
	"example.org/museum/internal/platform/web"
)

var Profile = pgapi.Profile{Owner: "museum", ServiceName: "museum-cards", Role: pgapi.Reader, StartupTimeout: 5 * time.Second}

type Config struct {
	pgapi.Config `yaml:",inline"`
	History      string `yaml:"History"`
}

func (c Config) Validate() error {
	if !strict.ValidUUID(c.History) {
		return configerr.New("cards").Field("History", configerr.Invalid)
	}
	return nil
}

type Key struct{ Museum, Exhibition, Locale string }
type Card struct {
	Key   Key
	Title string
}

const cardSQL = `SELECT title FROM app.cards WHERE museum=$1 AND exhibition=$2 AND locale=$3`

func Mount(mux *http.ServeMux, pool *pgxpool.Pool, c Config, life *proc.Scope, copies sharedread.Copies[Card]) (func(context.Context) error, error) {
	source, err := pgview.Attach(life, pool, 3)
	if err != nil {
		return nil, err
	}
	view, err := sharedread.New(source, sharedread.Projection[Key, Card]{
		Name: "cards", Participants: 3, LoadTimeout: 1500 * time.Millisecond,
		SharedKey: func(k Key) string {
			return "local:museum:display:primary:" + c.History + ":public:v1:" + k.Museum + ":" + k.Exhibition + ":" + k.Locale
		},
		AuthorizeDelivery: func(ctx context.Context, k Key) error {
			var published bool
			err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.cards WHERE museum=$1 AND exhibition=$2 AND locale=$3)`, k.Museum, k.Exhibition, k.Locale).Scan(&published)
			if err != nil {
				return err
			}
			if !published {
				return pgx.ErrNoRows
			}
			return nil
		},
		Load: func(ctx context.Context, k Key) (Card, error) {
			v := Card{Key: k}
			err := pool.QueryRow(ctx, cardSQL, k.Museum, k.Exhibition, k.Locale).Scan(&v.Title)
			return v, err
		},
		Validate: func(k Key, v Card) error {
			if v.Key != k || !catalog.ValidTitle(v.Title) {
				return postgres.ErrTarget
			}
			return nil
		},
	}, copies)
	if err != nil {
		return nil, err
	}
	api.HandlerWithOptions(handler{view}, api.StdHTTPServerOptions{BaseRouter: mux, ErrorHandlerFunc: web.BindingError})
	return func(ctx context.Context) error {
		if err := postgres.CheckReaderAccess(ctx, pool, "cards"); err != nil {
			return err
		}
		_, err := pool.Exec(ctx, cardSQL+" LIMIT 0", nil, nil, nil)
		return err
	}, nil
}

type handler struct{ view *sharedread.View[Key, Card] }

func (h handler) Card(w http.ResponseWriter, r *http.Request, museum, id, locale string) {
	if !web.RequirePathOnly(w, r) {
		return
	}
	if !strict.ValidUUID(museum) || !catalog.ValidTarget(id, locale) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	value, err := h.view.Get(r.Context(), Key{museum, id, locale})
	switch {
	case err == nil:
		web.JSON(w, http.StatusOK, struct {
			Title string `json:"title"`
		}{value.Title})
	case errors.Is(err, pgx.ErrNoRows):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Problem(w, http.StatusServiceUnavailable)
	}
}
