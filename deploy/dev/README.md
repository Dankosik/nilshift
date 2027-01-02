# Local Development Stack

Loopback-only local development harness for running a fail-closed TLS 1.3 + SCRAM-SHA-256 PostgreSQL 18 instance (and optional mTLS NATS JetStream broker) without weakening production defaults.

> **Warning:** Generated certificates, private keys, and credentials under `deploy/dev/.local/` are strictly for local loopback development on your workstation. Never commit them or reuse them in shared, staging, or production environments.

## Prerequisites

- Docker with Compose v2 (`docker compose`)
- `openssl`
- Go (matching `go.mod`)

## Quickstart (2 Commands)

1. Generate ephemeral loopback TLS certificates and SCRAM-SHA-256 credentials, start PostgreSQL 18 on `127.0.0.1:5432`, and provision the `invitations` database and roles using [deploy/postgres.sql](../postgres.sql):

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

## What `setup.sh` Provisions

All generated artifacts live in `deploy/dev/.local/`, which is ignored by `deploy/dev/.gitignore`:

- `deploy/dev/.local/certs/ca.crt`: ephemeral local CA bundle (for `CAFile` / `DATA_CA_FILE`).
- `deploy/dev/.local/certs/postgres.{crt,key}`: PostgreSQL server TLS keypair (`SAN: DNS:localhost,IP:127.0.0.1`).
- `deploy/dev/.local/certs/server.{crt,key}`: local HTTPS server TLS keypair for API binaries (`SAN: DNS:localhost,IP:127.0.0.1`).
- `deploy/dev/.local/certs/nats-{server,client}.{crt,key}`: server and client mTLS keypairs for optional NATS JetStream.
- `deploy/dev/.local/secrets/<owner>_<role>.password`: random single-line SCRAM-SHA-256 role passwords (`0600`).
- Least-privilege schemas (`app`, `migrations`), `search_path = app, pg_temp`, and database `CONNECT` grants matching `deploy/postgres.sql`.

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
