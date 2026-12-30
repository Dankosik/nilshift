//go:build integration

package database_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
)

type panicOnMarshal struct{}

func (panicOnMarshal) MarshalJSON() ([]byte, error) { panic("private response") }

func TestCommandReplyAfterCommit(t *testing.T) {
	pg := pgtest.Start(t)
	pg.Prepare(t, "calc", "app")
	admin := connect(t, pg.AdminDSN("calc"))
	sql(t, admin, platformSchema(t, "idempotency", "schema.sql"))
	sql(t, admin, `CREATE TABLE app.effects (id uuid PRIMARY KEY, quantity int NOT NULL);
		GRANT SELECT, INSERT ON app.effects TO calc_app`)
	gate := pg.Gate(t, "calc_app")
	parent, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	writer, err := postgres.NewPool(parent, "calc", gate.Config)
	check(t, err)
	defer writer.Close()
	check(t, writer.Ping(parent))
	type reply struct {
		ID    string `json:"id"`
		Extra any    `json:"extra,omitzero"`
	}
	reserve := command.JSON[int, *reply]{
		Operation: "reserve",
		Format:    idempotency.JSON[int, *reply]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
		Equal:     command.EqualValues[int],
	}
	attempt := command.Attempt[int, *reply]{
		TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Key: uuid.New().String(),
		Intent: 7, Candidate: &reply{ID: uuid.New().String()},
		ApplyTx: func(ctx context.Context, tx pgx.Tx, quantity int, saved *reply) error {
			_, err := tx.Exec(ctx, "INSERT INTO app.effects VALUES ($1,$2)", saved.ID, quantity)
			if err == nil {
				gate.Hold()
			}
			return err
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, saved *reply) (int, error) {
			var quantity int
			err := q.QueryRow(ctx, "SELECT quantity FROM app.effects WHERE id=$1", saved.ID).Scan(&quantity)
			return quantity, err
		},
	}
	ctx, cancel := context.WithCancel(parent)
	var pending sync.WaitGroup
	var result command.Result[*reply]
	pending.Go(func() {
		result, err = reserve.Do(ctx, postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: writer}), attempt)
	})
	defer func() {
		cancel()
		gate.Drop()
		pending.Wait()
	}()
	gate.Wait(t)
	assertSQL(t, parent, admin, `SELECT count(*)=1 FROM app.effects e JOIN app.request_receipt r
		ON r.response->>'id'=e.id::text WHERE e.id=$1 AND e.quantity=7 AND r.idempotency_key=$2`, attempt.Candidate.ID, attempt.Key)
	cancel()
	gate.Drop()
	pending.Wait()
	if !errors.Is(err, postgres.ErrCommitUnknown) || result != (command.Result[*reply]{}) {
		t.Fatalf("lost commit confirmation returned %+v, %v", result, err)
	}
	w := httptest.NewRecorder()
	if !pghttp.Handle(ctx, w, err) || w.Code != 500 || !strings.Contains(w.Body.String(), `"outcome_unknown"`) {
		t.Fatalf("cancellation hid the lost commit: %d %s", w.Code, w.Body)
	}

	reader := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: openPool(t, pg, "calc_app")})
	recovered, err := reserve.Do(parent, reader, attempt)
	check(t, err)
	if !recovered.Replayed() || recovered.Body().ID != attempt.Candidate.ID {
		t.Fatal("retry did not recover the committed result")
	}
	policy := &web.ActorPolicy[string]{
		Scopes:    []string{"reserve"},
		Authorize: func(context.Context) (string, error) { return attempt.PrincipalID, nil },
		Problem:   pghttp.Problems(nil),
	}
	mux, err := web.Protect(nil, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /reserve", "reserve", policy.Scopes, func(w http.ResponseWriter, r *http.Request) {
			pghttp.JSON(w, r, policy, 64, func(context.Context, string, string, struct{}) (command.Result[*reply], error) {
				return recovered, nil
			})
		})
	}, Policies: map[string]web.RoutePolicy{"reserve": policy.Route()}})
	check(t, err)
	server, err := web.New(web.LocalServer(service.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 256, MaxConcurrent: 1,
	}), mux)
	check(t, err)
	for _, extra := range []any{func() {}, panicOnMarshal{}, nil} {
		recovered.Body().Extra = extra
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/reserve", strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+attempt.Key+`"`)
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		if extra == nil {
			if w.Code != 201 || w.Header().Get("Idempotency-Replayed") != "true" || !strings.Contains(w.Body.String(), attempt.Candidate.ID) {
				t.Fatalf("recovered reply: %d %v %s", w.Code, w.Header(), w.Body)
			}
		} else if w.Code != 500 || w.Header().Get("Idempotency-Replayed") != "" || !strings.Contains(w.Body.String(), `"internal"`) {
			t.Fatalf("serialization failure published a replay: %d %v %s", w.Code, w.Header(), w.Body)
		}
	}
}
