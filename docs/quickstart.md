# Quickstart

[Building a service](building-a-service.md) · [Architecture](architecture/README.md) · [Local dev stack](../deploy/dev/README.md) · [Examples](../examples/README.md)

Go from a fresh clone to running a stateless HTTP API, starting local TLS 1.3 + SCRAM-SHA-256 PostgreSQL, executing migrations, and walking through a real idempotent operation with transactional mail enqueue in about 15 minutes.

## Prerequisites

Install the pinned toolchain and code generators from the repository root:

```sh
mise install
just tools
```

You also need Docker with Compose v2 (`docker compose`) and `openssl` for the local PostgreSQL step.

## Step 1: Run the stateless HTTP example

A stateless nilshift service needs no database, broker, or identity provider. Start the shipping quote service:

```sh
go run ./examples/http/cmd/api
```

In a second terminal, send a valid parcel and one with an unexpected field:

```sh
curl -i -H 'Content-Type: application/json' \
  --data '{"grams":1001}' \
  http://127.0.0.1:8082/v1/shipping

curl -i -H 'Content-Type: application/json' \
  --data '{"grams":1001,"discount":10}' \
  http://127.0.0.1:8082/v1/shipping
```

Expect `200 OK` with `{"cents":600}` for the valid request and `400 Bad Request` with `application/problem+json` for the unknown field.

The entire executable lives in `examples/http/cmd/api/main.go`:

```go
package main

import (
	"net/http"

	"example.com/backend/examples/http/internal/api"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/httpapi"
)

func main() {
	httpapi.Main("shipping", "examples/http/cmd/api/local.yaml", mount)
}

type shipping struct{ limit int64 }

func mount(mux *http.ServeMux, cfg service.LocalConfig) {
	api.HandlerWithOptions(shipping{cfg.MaxBytes}, api.StdHTTPServerOptions{
		BaseRouter:       mux,
		ErrorHandlerFunc: web.BindingError,
	})
}

func (s shipping) Quote(w http.ResponseWriter, r *http.Request) {
	parcel, ok := web.Decode[api.Parcel](w, r, s.limit)
	if !ok {
		return
	}
	if parcel.Grams < 1 || parcel.Grams > 30000 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	extraKilos := (parcel.Grams - 1) / 1000
	web.JSON(w, http.StatusOK, api.Price{Cents: 500 + 100*extraKilos})
}
```

The service owns only the tariff rule; `internal/platform/web` and `internal/platform/web/httpapi` handle strict YAML loading, body bounds, strict JSON decoding, RFC 9457 error formatting, concurrency limits, and graceful shutdown.

Press `Ctrl+C` to stop the example.

## Step 2: Start local TLS PostgreSQL and run migrations

nilshift pools fail closed on missing TLS verification or non-SCRAM credentials. Provision a loopback PostgreSQL 18 instance with ephemeral TLS 1.3 certificates, random SCRAM-SHA-256 passwords, and least-privilege `invitations` roles in one command:

```sh
bash deploy/dev/setup.sh invitations app,worker
```

Run the `invitations` migrator against that database (make sure no `PG*` environment variables are exported in your shell):

```sh
DATA_ADDRESS=127.0.0.1:5432 \
  DATA_PASSWORD_FILE=deploy/dev/.local/secrets/invitations_migrator.password \
  DATA_CA_FILE=deploy/dev/.local/certs/ca.crt \
  go run ./examples/invitations/cmd/migrate
```

The first run prints `applied=2` after installing the business tables, receipt table, River queue schema, and verified runtime grants. Running the command a second time prints `applied=0` while re-verifying all postconditions.

Seed a local dev member, launch the loopback TLS 1.3 OIDC issuer (`dev/localoidc`), and run `examples/invitations/cmd/api` against the generated local config (see [`deploy/dev/README.md`](../deploy/dev/README.md) for port overrides and details):

```sh
bash deploy/dev/setup.sh seed-invitations

# Terminal 1: start the loopback TLS 1.3 dev OIDC issuer and mint a Bearer token
go run ./dev/localoidc \
  -listen 127.0.0.1:9443 \
  -cert deploy/dev/.local/certs/server.crt \
  -key deploy/dev/.local/certs/server.key \
  -issuer https://127.0.0.1:9443/realms/local \
  -audience invitations \
  -client-id invitations-local \
  -subject alice \
  -scope "invitations.get invitations.create" \
  -token-file deploy/dev/.local/secrets/invitations.token

# Terminal 2: start the invitations HTTPS API
go run ./examples/invitations/cmd/api -f deploy/dev/.local/invitations.yaml

# Terminal 3: send the same Idempotency-Key twice
KEY='"30000000-0000-4000-8000-000000000001"'
TOKEN=$(< deploy/dev/.local/secrets/invitations.token)
curl -i --cacert deploy/dev/.local/certs/ca.crt \
  -X POST https://127.0.0.1:8443/v1/invitations \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: ${KEY}" \
  -d '{"email":"alex@example.test"}'
```

The first `curl` returns `201 Created` with `Idempotency-Replayed: false`; repeating the exact same request returns `201 Created` with `Idempotency-Replayed: true` and the identical invitation ID without queuing a second email.

The migrator binary (`examples/invitations/cmd/migrate/main.go`) combines the mail producer profile with receipt verification:

```go
package main

import (
	"example.com/backend/examples/invitations/schema"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	opts := mailmigrate.AppProducer("invitations", migrate.Input{
		FS:        schema.Files,
		VerifySQL: schema.Verify,
	})
	opts.WithChecks(migrate.Receipts()).Main()
}
```

You can also run the end-to-end invitations integration suite (which launches an isolated disposable database and test OIDC issuer to exercise lost replies, HTTP-to-Go recovery, contention, and revocation):

```sh
go test -count=1 -v -tags=integration ./examples/invitations/integration
```

## Step 3: Anatomy of a nilshift product operation

Inspect `examples/invitations` to see how product business logic stays decoupled from HTTP and generated bindings.

### 1. Define a typed receipt command

In `examples/invitations/service.go` and `examples/invitations/invite.go`, the product package imports only PostgreSQL, idempotency, and mail enqueue packages—never `net/http` or generated API types.

```go
func observer(pool *pgxpool.Pool) postgres.Observer {
	return postgres.Observer{Pool: pool, Message: "invitations", MapError: command.MapError}
}

func Attach(life *proc.Scope, pool *pgxpool.Pool, teamID string, timeoutMillis int64) (*Service, error) {
	if !strict.ValidUUID(teamID) {
		return nil, command.ErrInvalid
	}
	if err := create.Validate(); err != nil {
		return nil, err
	}
	db, err := postgres.DefaultWriteBudget().Bind(timeoutMillis, observer(pool))
	if err != nil {
		return nil, err
	}
	enqueue, err := mailjob.Attach(life, pool, delivery)
	if err != nil {
		return nil, err
	}
	return &Service{team: teamID, db: db, enqueue: enqueue}, nil
}
```

The command definition binds operation name, receipt format versions, HTTP status, and intent equality. Inside `ApplyTx`, the winning write locks the member row, inserts the invitation, and wraps the mandatory mail enqueue in `command.Required(...)` so an enqueue failure rolls back the entire transaction:

```go
var create = command.JSON[string, Created]{
	Operation: "invitations.create",
	Format:    idempotency.JSON[string, Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 201},
	Equal:     command.EqualValues[string],
}

func (s *Service) Create(ctx context.Context, member Member, key string, invite Invite) (command.Result[Created], error) {
	if member.service != s || member.account == "" {
		return command.Result[Created]{}, command.ErrDenied
	}
	email := invite.Email
	if !strict.ValidBareEmail(email) {
		return command.Result[Created]{}, ErrInvalidEmail
	}
	if _, domain, ok := strings.Cut(email, "@"); !ok || !strict.EqualFoldASCII(domain, "example.test") {
		return command.Result[Created]{}, command.ErrDenied
	}
	return create.Do(ctx, s.db, command.Attempt[string, Created]{
		TenantID:    s.team,
		PrincipalID: member.account,
		Key:         key,
		Intent:      email,
		Candidate:   Created{ID: uuid.New().String()},
		ApplyTx: func(ctx context.Context, tx pgx.Tx, address string, inv Created, _ time.Time) error {
			return s.insertInvitation(ctx, tx, member.account, address, inv.ID)
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, inv Created) (string, error) {
			if !strict.ValidUUID(inv.ID) {
				return "", idempotency.ErrUnresolved
			}
			var address string
			err := q.QueryRow(ctx, replaySQL, s.team, member.account, inv.ID).Scan(&address)
			if errors.Is(err, pgx.ErrNoRows) {
				return "", command.ErrDenied
			}
			return address, err
		},
	})
}

func (s *Service) insertInvitation(ctx context.Context, tx pgx.Tx, account, email, id string) error {
	if err := s.lockMember(ctx, tx, account); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id,team_id,created_by,email) VALUES ($1,$2,$3,$4)`, id, s.team, account, email)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return command.Required(s.enqueue(ctx, tx, id))
}
```

### 2. Wire the HTTP transport and Bearer runner

The transport package (`examples/invitations/invitationshttp/http.go`) owns config validation, OAuth/OIDC Bearer policy, request decoding, and error mapping. `pghttp.JSON` enforces fail-closed ordering—actor authentication, `Idempotency-Key` validation, empty query check, strict JSON decoding, command execution, and RFC 9457 / `Idempotency-Replayed` writing:

```go
func Mount(pool *pgxpool.Pool, c Config, life *proc.Scope) (bearerapi.API, error) {
	service, err := invitations.Attach(life, pool, c.TeamID, c.TimeoutMillis)
	if err != nil {
		return bearerapi.API{}, err
	}
	authorize := func(ctx context.Context, access identity.Access) (invitations.Member, error) {
		return service.Member(ctx, invitations.Subject{Issuer: access.Issuer, Name: access.Subject})
	}
	policy := bearer.ActorPolicy([]string{"invitations.get", "invitations.create"}, authorize, pghttp.Problems(nil))
	s := &server{service: service, limit: c.MaxBytes, policy: policy}
	routes := web.Routes{
		Register: api.Register(s),
		Policies: map[string]web.RoutePolicy{api.OperationCreateInvitation: policy.Route()},
	}
	return bearerapi.API{Routes: []web.Routes{routes}, Checks: invitations.Checks(pool)}, nil
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, _ api.CreateInvitationParams) {
	pghttp.JSON(w, r, s.policy, s.limit, s.create)
}
```

The binary entry point (`examples/invitations/cmd/api/main.go`) passes process identity, startup timeout, and write budgets to `bearerapi.Main`:

```go
func main() {
	bearerapi.Main(bearerapi.Options{
		Owner:          "invitations",
		ServiceName:    "invitations",
		StartupTimeout: 3 * time.Second,
		Writes:         []postgres.WriteBudget{postgres.DefaultWriteBudget()},
	}, invitationshttp.Mount)
}
```

### 3. Add schema and access readiness checks

Every PostgreSQL runner checks schema compatibility once at startup and effective runtime privileges at startup and `/readyz`. Combine product checks with receipt checks using `command.WithReceipts` (`examples/invitations/access.go`):

```go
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
```

### 4. Explore platform contracts with `go doc`

List all platform packages and inspect any exported contract directly from the module root:

```sh
go list -f '{{.ImportPath}} {{.Name}}' ./internal/platform/...
go doc -all ./internal/platform/postgres
go doc -all ./internal/platform/idempotency/command
go doc -all ./internal/platform/web/bearerapi
```

## Step 4: Create your own service in a product repository

After copying the platform into your product repository (see [ADR 003](decisions/003-distribution.md)), scaffold migrations and OpenAPI bindings for a new service (for example `approvals`):

1. **Scaffold and verify platform SQL snapshots:**

   ```sh
   bash dev/migrations.sh add approvals/schema/migrations receipts mail-app
   bash dev/migrations.sh check approvals/schema/migrations
   ```

2. **Configure and generate Bearer HTTP bindings** from `approvals/api/openapi.yaml` using the supplied generator profile (`dev/generate/bearer.yaml` and `dev/generate/bearer.tmpl`). Run via `just` (which prepends `.tools/bin` installed by `just tools` to `PATH`):

   ```sh
   cp dev/generate/bearer.yaml approvals/api/oapi-codegen.yaml
   just generate http approvals/api
   just check-http approvals/api
   ```

   Adjust the relative `server-handler.tmpl` path in `oapi-codegen.yaml` when the API directory sits deeper than two levels below the product root (for example `../../../dev/generate/bearer.tmpl` under `services/approvals/api`). If invoking `go run ./dev/generate` directly outside `just`, add `.tools/bin` to `PATH` first.

3. **Run unit tests with the race detector:**

   ```sh
   go test -race -count=1 ./approvals/...
   ```

## Step 5: Teardown and next steps

Stop and remove the local development containers, ephemeral volumes, and generated credentials under `deploy/dev/.local/`:

```sh
bash deploy/dev/setup.sh down
```

Continue from here:

* [Building a service](building-a-service.md) — decision guide, capability routing, and handoff checklist.
* [HTTP, OpenAPI, and Authentication](guides/http-and-auth.md) — server profiles, Bearer APIs, browser BFF sessions, admission limits, config, and diagnostics.
* [PostgreSQL and Idempotency](guides/postgres-and-idempotency.md) — provisioning, transactions, history and receipt commands, lost-reply recovery, and upgrade rehearsals.
* [Background Jobs and Email](guides/jobs-and-mail.md) — River workers, maintenance plans, retention cleanup, and transactional email.
* [Messaging, Webhooks, and Payments](guides/messaging-and-webhooks.md) — outbox/inbox JetStream workflows, signed webhooks, payments, and outbound HTTPS providers.
* [RPC and User Delegation](guides/rpc-and-delegation.md) — workload mTLS unary gRPC and RFC 8693 delegated portals.
* [Embedding in Existing Hosts](guides/existing-hosts.md) — mounting operations or handlers into an existing server while preserving host ownership.
* [Files, Exports, and Display Caching](guides/files-exports-and-cache.md) — S3 private attachments, bounded async exports, shared display reads, Valkey, and cursor pagination.
