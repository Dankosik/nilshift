# Local Development Stack

Loopback-only local development harness for running a fail-closed TLS 1.3 + SCRAM-SHA-256 PostgreSQL 18 instance, a local loopback TLS 1.3 OIDC + JWKS issuer (`dev/localoidc`), and an optional mTLS NATS JetStream broker without weakening production defaults.

> **Warning:** Generated certificates, private keys, tokens, and credentials under `deploy/dev/.local/` are strictly for local loopback development on your workstation. Never commit them or reuse them in shared, staging, or production environments.

## Prerequisites

- Docker with Compose v2 (`docker compose`)
- `openssl`
- Go (matching `go.mod`)
- `curl`

## Quickstart (`examples/invitations/cmd/api`)

1. Generate ephemeral loopback TLS certificates, SCRAM-SHA-256 credentials, and `deploy/dev/.local/invitations.yaml`, start PostgreSQL 18 on `127.0.0.1:5432`, and provision the `invitations` database and roles using [deploy/postgres.sql](../postgres.sql):

   ```bash
   bash deploy/dev/setup.sh invitations app,worker
   ```

2. Run the `invitations` schema and River migrations against the live local PostgreSQL instance (ensure no `PG*` environment variables are exported in your shell):

   ```bash
   DATA_ADDRESS=127.0.0.1:5432 \
     DATA_PASSWORD_FILE=deploy/dev/.local/secrets/invitations_migrator.password \
     DATA_CA_FILE=deploy/dev/.local/certs/ca.crt \
     go run ./examples/invitations/cmd/migrate
   ```

   A successful first run prints `applied=2` (and `applied=0` on subsequent idempotent runs).

3. Seed the local development team member (`issuer=https://127.0.0.1:9443/realms/local`, `subject=alice`, `team_id=11111111-1111-4111-8111-111111111111`, idempotent):

   ```bash
   bash deploy/dev/setup.sh seed-invitations
   ```

4. Start the loopback-only TLS 1.3 OIDC + JWKS issuer in a terminal. It refuses non-loopback listen addresses, serves `/.well-known/openid-configuration` (under `/realms/local`) and `/jwks.json` over TLS 1.3, and writes a signed RFC 9068 `at+jwt` Bearer token with `0600` permissions:

   ```bash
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
   ```

5. Start `examples/invitations/cmd/api` in another terminal using the generated local config:

   ```bash
   go run ./examples/invitations/cmd/api -f deploy/dev/.local/invitations.yaml
   ```

6. Send the same idempotent `POST /v1/invitations` request twice using the same quoted UUID `Idempotency-Key` (the example service accepts `@example.test` recipient addresses):

   ```bash
   KEY='"30000000-0000-4000-8000-000000000001"'
   TOKEN=$(< deploy/dev/.local/secrets/invitations.token)

   curl -i --cacert deploy/dev/.local/certs/ca.crt \
     -X POST https://127.0.0.1:8443/v1/invitations \
     -H "Authorization: Bearer ${TOKEN}" \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: ${KEY}" \
     -d '{"email":"alex@example.test"}'
   ```

   Run the same `curl` command a second time:

   - First call returns `201 Created` with `Idempotency-Replayed: false` and `{"id":"<uuid>"}`.
   - Second call returns `201 Created` with `Idempotency-Replayed: true` and the identical `{"id":"<uuid>"}` response without creating a second invitation or mail job.

## What `setup.sh` Provisions

All generated artifacts live in `deploy/dev/.local/`, which is ignored by `deploy/dev/.gitignore`:

- `deploy/dev/.local/certs/ca.crt`: ephemeral 30-day local CA bundle (for `CAFile` / `DATA_CA_FILE`).
- `deploy/dev/.local/certs/postgres.{crt,key}`: PostgreSQL server TLS keypair (`SAN: DNS:localhost,IP:127.0.0.1`).
- `deploy/dev/.local/certs/server.{crt,key}`: local HTTPS server TLS keypair for API binaries and `dev/localoidc` (`SAN: DNS:localhost,IP:127.0.0.1`).
- `deploy/dev/.local/certs/nats-{server,client}.{crt,key}`: server and client mTLS keypairs for optional NATS JetStream.
- `deploy/dev/.local/secrets/<owner>_<role>.password`: random single-line SCRAM-SHA-256 role passwords (`0600`).
- `deploy/dev/.local/invitations.yaml`: runnable local config for `examples/invitations/cmd/api` (written when provisioning `invitations` with the `app` role).
- Least-privilege schemas (`app`, `migrations`), `search_path = app, pg_temp`, and database `CONNECT` grants matching `deploy/postgres.sql`.

Re-running `bash deploy/dev/setup.sh` checks certificate expiry with `openssl x509 -checkend 86400` and automatically renews any CA or leaf certificate expiring within 24 hours (recreating the PostgreSQL container when `postgres.crt` rotates so the refreshed certificate takes effect immediately).

Example runtime PostgreSQL configuration block:

```yaml
Postgres:
  Address: 127.0.0.1:5432
  Database: invitations
  User: invitations_app
  PasswordFile: deploy/dev/.local/secrets/invitations_app.password
  CAFile: deploy/dev/.local/certs/ca.crt
  MaxConns: 4
```

To provision another service owner on the same local PostgreSQL instance, re-run `setup.sh` with a different owner and role set (`app`, `worker`, `app,worker`, or `app,worker,webhook`):

```bash
bash deploy/dev/setup.sh billing app
```

## Optional Port and Project Overrides

When running in parallel worktrees or on machines with busy default ports, override the Compose project name or loopback ports via environment variables (keep the same overrides across `setup.sh`, `seed-invitations`, `localoidc`, and `down`):

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `NILSHIFT_DEV_PROJECT` | `nilshift-dev` | Docker Compose project name |
| `NILSHIFT_DEV_PG_PORT` | `5432` | Loopback host port for PostgreSQL (`127.0.0.1`) |
| `NILSHIFT_DEV_NATS_PORT` | `4222` | Loopback host port for NATS JetStream (`127.0.0.1`) |
| `NILSHIFT_DEV_OIDC_PORT` | `9443` | Loopback port for `dev/localoidc` in generated `invitations.yaml` and seeding |
| `NILSHIFT_DEV_API_PORT` | `8443` | Loopback listen port in generated `invitations.yaml` |

## Optional NATS JetStream (`messaging` Profile)

After running `setup.sh`, start the local mTLS JetStream broker on `127.0.0.1:4222`:

```bash
docker compose -f deploy/dev/compose.yaml --profile messaging up -d --wait nats
```

Example JetStream client configuration block:

```yaml
URL: tls://127.0.0.1:4222
CAFile: deploy/dev/.local/certs/ca.crt
CertFile: deploy/dev/.local/certs/nats-client.crt
KeyFile: deploy/dev/.local/certs/nats-client.key
InboxPrefix: _INBOX.local_dev
```

## Teardown

Stop and remove all local containers, ephemeral volumes, and generated files under `deploy/dev/.local/`:

```bash
bash deploy/dev/setup.sh down
```
