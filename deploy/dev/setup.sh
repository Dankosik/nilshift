#!/usr/bin/env bash
set -euo pipefail

export LC_ALL=C

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd -- "$script_dir/../.." && pwd)
compose_file="$script_dir/compose.yaml"
postgres_sql="$repo_root/deploy/postgres.sql"
local_dir="$script_dir/.local"
certs_dir="$local_dir/certs"
secrets_dir="$local_dir/secrets"
postgres_dir="$local_dir/postgres"
nats_dir="$local_dir/nats"

project_name="${NILSHIFT_DEV_PROJECT:-nilshift-dev}"
pg_port="${NILSHIFT_DEV_PG_PORT:-5432}"
nats_port="${NILSHIFT_DEV_NATS_PORT:-4222}"
oidc_port="${NILSHIFT_DEV_OIDC_PORT:-9443}"
api_port="${NILSHIFT_DEV_API_PORT:-8443}"

invitations_team_id="11111111-1111-4111-8111-111111111111"
invitations_account_id="22222222-2222-4222-8222-222222222222"
invitations_issuer="https://127.0.0.1:${oidc_port}/realms/local"
invitations_audience="invitations"
invitations_client_id="invitations-local"
invitations_subject="alice"
invitations_scope="invitations.get invitations.create"

tmp_dir=""
regenerated_postgres_cert=0

cleanup() {
  if [[ -n "$tmp_dir" && -d "$tmp_dir" ]]; then
    rm -rf "$tmp_dir"
  fi
}

usage() {
  cat <<'EOF'
Usage:
  bash deploy/dev/setup.sh [owner [roles]]
  bash deploy/dev/setup.sh seed-invitations
  bash deploy/dev/setup.sh oidc
  bash deploy/dev/setup.sh down | --down | teardown

Local loopback development setup ONLY. Never use generated certs or credentials
outside your local workstation.

Defaults:
  owner  invitations (must match ^[a-z][a-z0-9]{0,30}$)
  roles  app,worker  (allowed: app, worker, app,worker, app,worker,webhook)

Optional environment overrides (defaults shown):
  NILSHIFT_DEV_PROJECT=nilshift-dev
  NILSHIFT_DEV_PG_PORT=5432
  NILSHIFT_DEV_NATS_PORT=4222
  NILSHIFT_DEV_OIDC_PORT=9443
  NILSHIFT_DEV_API_PORT=8443
EOF
}

validate_port() {
  local name="$1"
  local value="$2"
  if [[ ! "$value" =~ ^[1-9][0-9]{0,4}$ ]] || ((value < 1 || value > 65535)); then
    printf 'Invalid %s=%q: expected TCP port in 1..65535\n' "$name" "$value" >&2
    exit 2
  fi
}

validate_env_overrides() {
  if [[ ! "$project_name" =~ ^[a-z0-9][a-z0-9_-]{0,62}$ ]]; then
    printf 'Invalid NILSHIFT_DEV_PROJECT=%q: must match ^[a-z0-9][a-z0-9_-]{0,62}$\n' "$project_name" >&2
    exit 2
  fi
  validate_port NILSHIFT_DEV_PG_PORT "$pg_port"
  validate_port NILSHIFT_DEV_NATS_PORT "$nats_port"
  validate_port NILSHIFT_DEV_OIDC_PORT "$oidc_port"
  validate_port NILSHIFT_DEV_API_PORT "$api_port"

  if [[ "$pg_port" == "$nats_port" || "$pg_port" == "$oidc_port" || "$pg_port" == "$api_port" || "$nats_port" == "$oidc_port" || "$nats_port" == "$api_port" || "$oidc_port" == "$api_port" ]]; then
    printf 'Local development ports must be distinct (pg=%s nats=%s oidc=%s api=%s)\n' \
      "$pg_port" "$nats_port" "$oidc_port" "$api_port" >&2
    exit 2
  fi

  export NILSHIFT_DEV_PROJECT="$project_name"
  export NILSHIFT_DEV_PG_PORT="$pg_port"
  export NILSHIFT_DEV_NATS_PORT="$nats_port"
}

require_cmd() {
  local name="$1"
  if ! command -v "$name" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "$name" >&2
    exit 1
  fi
}

require_docker() {
  require_cmd docker
  if ! docker compose version >/dev/null 2>&1; then
    printf 'Docker Compose v2 ("docker compose") is required.\n' >&2
    exit 1
  fi
  if ! docker info >/dev/null 2>&1; then
    printf 'Docker daemon is not reachable. Start Docker and retry.\n' >&2
    exit 1
  fi
}

teardown() {
  validate_env_overrides
  require_docker
  docker compose --profile messaging -f "$compose_file" down -v --remove-orphans
  rm -rf "$local_dir"
  printf 'Local development stack stopped and %s removed.\n' "$local_dir"
}

refuse_symlink() {
  local path="$1"
  if [[ -L "$path" ]]; then
    printf 'Refusing symlink at %s\n' "$path" >&2
    exit 1
  fi
}

ensure_secret_file() {
  local path="$1"
  local value
  refuse_symlink "$path"
  if [[ -f "$path" && -s "$path" ]]; then
    chmod 0600 "$path"
    return 0
  fi
  value=$(openssl rand -hex 24)
  (
    umask 077
    printf '%s\n' "$value" >"$path"
  )
  chmod 0600 "$path"
}

generate_ca() {
  local ca_cnf="$tmp_dir/ca.cnf"
  refuse_symlink "$certs_dir/ca.key"
  refuse_symlink "$certs_dir/ca.crt"
  cat >"$ca_cnf" <<'EOF'
[req]
distinguished_name = dn
x509_extensions = v3_ca
prompt = no

[dn]
CN = nilshift-local-dev-ca

[v3_ca]
basicConstraints = critical, CA:TRUE, pathlen:0
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
EOF
  (
    umask 077
    openssl genpkey -algorithm EC \
      -pkeyopt ec_paramgen_curve:prime256v1 \
      -pkeyopt ec_param_enc:named_curve \
      -out "$certs_dir/ca.key" >/dev/null 2>&1
  )
  chmod 0600 "$certs_dir/ca.key"
  openssl req -new -x509 -sha256 -days 30 \
    -key "$certs_dir/ca.key" \
    -config "$ca_cnf" \
    -out "$certs_dir/ca.crt" >/dev/null 2>&1
  chmod 0644 "$certs_dir/ca.crt"
}

issue_leaf_cert() {
  local name="$1"
  local cn="$2"
  local eku="$3"
  local san="$4"
  local csr_cnf="$tmp_dir/${name}.csr.cnf"
  local ext_cnf="$tmp_dir/${name}.ext.cnf"
  local csr_file="$tmp_dir/${name}.csr"
  local key_file="$certs_dir/${name}.key"
  local crt_file="$certs_dir/${name}.crt"
  refuse_symlink "$key_file"
  refuse_symlink "$crt_file"

  cat >"$csr_cnf" <<EOF
[req]
distinguished_name = dn
prompt = no

[dn]
CN = ${cn}
EOF

  cat >"$ext_cnf" <<EOF
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = ${eku}
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
EOF
  if [[ -n "$san" ]]; then
    printf 'subjectAltName = %s\n' "$san" >>"$ext_cnf"
  fi

  (
    umask 077
    openssl genpkey -algorithm EC \
      -pkeyopt ec_paramgen_curve:prime256v1 \
      -pkeyopt ec_param_enc:named_curve \
      -out "$key_file" >/dev/null 2>&1
  )
  chmod 0600 "$key_file"

  openssl req -new -sha256 \
    -key "$key_file" \
    -config "$csr_cnf" \
    -out "$csr_file" >/dev/null 2>&1

  openssl x509 -req -sha256 -days 30 \
    -in "$csr_file" \
    -CA "$certs_dir/ca.crt" \
    -CAkey "$certs_dir/ca.key" \
    -CAcreateserial \
    -CAserial "$tmp_dir/ca.srl" \
    -extfile "$ext_cnf" \
    -out "$crt_file" >/dev/null 2>&1
  chmod 0644 "$crt_file"

  openssl verify -CAfile "$certs_dir/ca.crt" "$crt_file" >/dev/null
}

ensure_certs() {
  local regenerated_ca=0
  regenerated_postgres_cert=0
  refuse_symlink "$certs_dir/ca.crt"
  refuse_symlink "$certs_dir/ca.key"
  if [[ ! -f "$certs_dir/ca.crt" || ! -f "$certs_dir/ca.key" ]] ||
    ! openssl x509 -checkend 86400 -noout -in "$certs_dir/ca.crt" >/dev/null 2>&1; then
    generate_ca
    regenerated_ca=1
  fi

  local leaf
  for leaf in \
    "postgres|localhost|serverAuth|DNS:localhost,IP:127.0.0.1" \
    "server|localhost|serverAuth|DNS:localhost,IP:127.0.0.1" \
    "nats-server|localhost|serverAuth|DNS:localhost,IP:127.0.0.1" \
    "nats-client|local_dev|clientAuth|"; do
    local name cn eku san crt_file key_file
    IFS='|' read -r name cn eku san <<<"$leaf"
    crt_file="$certs_dir/${name}.crt"
    key_file="$certs_dir/${name}.key"
    refuse_symlink "$crt_file"
    refuse_symlink "$key_file"
    if [[ "$regenerated_ca" -eq 1 || ! -f "$crt_file" || ! -f "$key_file" ]] ||
      ! openssl x509 -checkend 86400 -noout -in "$crt_file" >/dev/null 2>&1 ||
      ! openssl verify -CAfile "$certs_dir/ca.crt" "$crt_file" >/dev/null 2>&1; then
      issue_leaf_cert "$name" "$cn" "$eku" "$san"
      if [[ "$name" == "postgres" ]]; then
        regenerated_postgres_cert=1
      fi
    fi
  done
}

write_service_configs() {
  printf '*\n' >"$local_dir/.gitignore"

  cat >"$postgres_dir/pg_hba.conf" <<'EOF'
# Local loopback development ONLY: Unix socket for container-local setup;
# all TCP connections require TLS and SCRAM-SHA-256.
local all postgres trust
hostssl all all 0.0.0.0/0 scram-sha-256
hostssl all all ::/0 scram-sha-256
EOF
  chmod 0644 "$postgres_dir/pg_hba.conf"

  cat >"$nats_dir/nats.conf" <<'EOF'
# Local loopback development ONLY.
host: "0.0.0.0"
port: 4222
http: "127.0.0.1:8222"
max_payload: 131072
jetstream {
  store_dir: "/data/jetstream"
  max_file_store: 128MB
  max_memory_store: 16MB
  sync_interval: always
}
tls {
  cert_file: "/certs/nats-server.crt"
  key_file: "/certs/nats-server.key"
  ca_file: "/certs/ca.crt"
  verify: true
}
EOF
  chmod 0644 "$nats_dir/nats.conf"
}

render_invitations_config() {
  cat <<EOF
# Local loopback development configuration for examples/invitations/cmd/api ONLY.
# Generated by deploy/dev/setup.sh. Never use outside your local workstation.
ListenOn: 127.0.0.1:${api_port}
TimeoutMillis: 2000
ShutdownWaitMillis: 5000
MaxBytes: 512
MaxConcurrent: 8
TLS:
  CertFile: deploy/dev/.local/certs/server.crt
  KeyFile: deploy/dev/.local/certs/server.key
TeamID: ${invitations_team_id}
Identity:
  Issuer: ${invitations_issuer}
  CAFile: deploy/dev/.local/certs/ca.crt
  ClientID: ${invitations_client_id}
  Audience: ${invitations_audience}
Postgres:
  Address: 127.0.0.1:${pg_port}
  Database: invitations
  User: invitations_app
  PasswordFile: deploy/dev/.local/secrets/invitations_app.password
  CAFile: deploy/dev/.local/certs/ca.crt
  MaxConns: 4
EOF
}

write_invitations_config() {
  local cfg_file="$local_dir/invitations.yaml"
  refuse_symlink "$cfg_file"
  (
    umask 077
    render_invitations_config >"$cfg_file"
  )
  chmod 0600 "$cfg_file"
}

psql_cmd=(
  docker compose -f "$compose_file" exec -T postgres
  psql -X -qAt -v ON_ERROR_STOP=1 -U postgres -d postgres
)

set_role_credentials() {
  local owner="$1"
  local role="$2"
  local login="${owner}_${role}"
  local secret_file="$secrets_dir/${login}.password"
  local pw escaped_pw

  ensure_secret_file "$secret_file"
  IFS= read -r pw <"$secret_file"
  if [[ -z "$pw" ]]; then
    printf 'Secret file %s is empty.\n' "$secret_file" >&2
    exit 1
  fi
  escaped_pw=${pw//\'/\'\'}

  {
    printf 'ALTER ROLE "%s" WITH PASSWORD '\''%s'\'';\n' "$login" "$escaped_pw"
    if [[ "$role" != "migrator" ]]; then
      printf 'GRANT CONNECT ON DATABASE "%s" TO "%s";\n' "$owner" "$login"
    fi
  } | "${psql_cmd[@]}" >/dev/null
}

seed_invitations() {
  validate_env_overrides
  require_docker

  local db_exists
  if ! db_exists=$("${psql_cmd[@]}" <<<"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = 'invitations');"); then
    printf 'Local PostgreSQL is not running. Run "bash deploy/dev/setup.sh invitations app,worker" first.\n' >&2
    exit 1
  fi
  if [[ "$db_exists" != "t" ]]; then
    printf 'Database "invitations" does not exist. Run "bash deploy/dev/setup.sh invitations app,worker" first.\n' >&2
    exit 1
  fi

  local psql_invitations=(
    docker compose -f "$compose_file" exec -T postgres
    psql -X -qAt -v ON_ERROR_STOP=1 -U postgres -d invitations
  )

  local tables_ready
  tables_ready=$("${psql_invitations[@]}" <<<"SELECT to_regclass('app.invitation_accounts') IS NOT NULL AND to_regclass('app.team_members') IS NOT NULL;")
  if [[ "$tables_ready" != "t" ]]; then
    printf 'Invitations tables are missing. Run migrations ("go run ./examples/invitations/cmd/migrate") before seeding.\n' >&2
    exit 1
  fi

  "${psql_invitations[@]}" \
    -v "issuer=${invitations_issuer}" \
    -v "subject=${invitations_subject}" \
    -v "team_id=${invitations_team_id}" \
    -v "account_id=${invitations_account_id}" >/dev/null <<'EOF'
BEGIN;
INSERT INTO app.invitation_accounts (issuer, subject, account_id)
VALUES (:'issuer', :'subject', :'account_id'::uuid)
ON CONFLICT (issuer, subject) DO NOTHING;

INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
SELECT :'team_id'::uuid, account_id, true, true, true
FROM app.invitation_accounts
WHERE issuer = :'issuer' AND subject = :'subject'
ON CONFLICT (team_id, account_id) DO NOTHING;
COMMIT;
EOF

  cat <<EOF
Seeded local development invitations member (idempotent):
  issuer:  ${invitations_issuer}
  subject: ${invitations_subject}
  team_id: ${invitations_team_id}
EOF
}

run_local_oidc() {
  validate_env_overrides
  require_cmd go
  if [[ ! -f "$certs_dir/server.crt" || ! -f "$certs_dir/server.key" ]]; then
    printf 'Local dev TLS certificates are missing. Run "bash deploy/dev/setup.sh invitations app,worker" first.\n' >&2
    exit 1
  fi
  mkdir -p "$secrets_dir"
  chmod 0700 "$local_dir" "$secrets_dir"
  exec go -C "$repo_root" run ./dev/localoidc \
    -listen "127.0.0.1:${oidc_port}" \
    -cert "$certs_dir/server.crt" \
    -key "$certs_dir/server.key" \
    -issuer "${invitations_issuer}" \
    -audience "${invitations_audience}" \
    -client-id "${invitations_client_id}" \
    -subject "${invitations_subject}" \
    -scope "${invitations_scope}" \
    -token-file "$secrets_dir/invitations.token"
}

main() {
  trap cleanup EXIT

  local owner="invitations"
  local roles="app,worker"

  case "$#" in
    0) ;;
    1)
      case "$1" in
        -h | --help)
          usage
          exit 0
          ;;
        down | --down | teardown)
          teardown
          exit 0
          ;;
        seed-invitations)
          seed_invitations
          exit 0
          ;;
        oidc)
          run_local_oidc
          ;;
        *)
          owner="$1"
          ;;
      esac
      ;;
    2)
      owner="$1"
      roles="$2"
      ;;
    *)
      usage >&2
      exit 2
      ;;
  esac

  if [[ ! "$owner" =~ ^[a-z][a-z0-9]{0,30}$ ]]; then
    printf 'Invalid owner %q: must match ^[a-z][a-z0-9]{0,30}$\n' "$owner" >&2
    exit 2
  fi

  case "$roles" in
    app | worker | app,worker | app,worker,webhook) ;;
    *)
      printf 'Invalid roles %q: expected app, worker, app,worker, or app,worker,webhook\n' "$roles" >&2
      exit 2
      ;;
  esac

  validate_env_overrides
  require_cmd openssl
  require_docker

  if [[ ! -f "$postgres_sql" ]]; then
    printf 'Missing provisioning script: %s\n' "$postgres_sql" >&2
    exit 1
  fi

  tmp_dir=$(mktemp -d)
  mkdir -p "$certs_dir" "$secrets_dir" "$postgres_dir" "$nats_dir"
  chmod 0700 "$local_dir" "$secrets_dir"

  write_service_configs
  ensure_certs
  ensure_secret_file "$secrets_dir/postgres.password"

  local up_args=(-f "$compose_file" up -d --wait)
  if [[ "$regenerated_postgres_cert" -eq 1 ]]; then
    up_args+=(--force-recreate)
  fi
  docker compose "${up_args[@]}" postgres

  local ssl_state hba_ok
  ssl_state=$("${psql_cmd[@]}" -c "SHOW ssl;")
  if [[ "$ssl_state" != "on" ]]; then
    printf 'Expected PostgreSQL ssl=on, got %q.\n' "$ssl_state" >&2
    exit 1
  fi
  hba_ok=$("${psql_cmd[@]}" -c "SELECT count(*) >= 1 AND bool_and(type = 'hostssl' AND auth_method = 'scram-sha-256') FROM pg_hba_file_rules WHERE type LIKE 'host%';")
  if [[ "$hba_ok" != "t" ]]; then
    printf 'PostgreSQL host authentication policy does not require TLS + SCRAM-SHA-256.\n' >&2
    exit 1
  fi

  local role_list=()
  IFS=',' read -r -a role_list <<<"$roles"

  local db_exists
  db_exists=$("${psql_cmd[@]}" -v "owner=$owner" <<<"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = :'owner');")
  if [[ "$db_exists" != "t" ]]; then
    "${psql_cmd[@]}" -v "owner=$owner" -v "roles=$roles" <"$postgres_sql" >/dev/null
  else
    local role login role_exists
    for role in migrator "${role_list[@]}"; do
      login="${owner}_${role}"
      role_exists=$("${psql_cmd[@]}" -v "login=$login" <<<"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = :'login');")
      if [[ "$role_exists" != "t" ]]; then
        printf 'Database %q already exists without role %q. Run "bash deploy/dev/setup.sh down" to reset local state.\n' "$owner" "$login" >&2
        exit 1
      fi
    done
  fi

  local role
  set_role_credentials "$owner" "migrator"
  for role in "${role_list[@]}"; do
    set_role_credentials "$owner" "$role"
  done

  local wrote_invitations_config=0
  if [[ "$owner" == "invitations" ]]; then
    case "$roles" in
      app | app,worker | app,worker,webhook)
        write_invitations_config
        wrote_invitations_config=1
        ;;
    esac
  fi

  local primary_role="${role_list[0]}"
  local migrate_target="./cmd/migrate"
  case "$owner" in
    invitations) migrate_target="./examples/invitations/cmd/migrate" ;;
    fulfillment) migrate_target="./examples/worker/cmd/migrate" ;;
  esac

  cat <<EOF

Local loopback development PostgreSQL is ready (TLS 1.3 verify-full + SCRAM-SHA-256).
WARNING: Generated certificates and passwords in deploy/dev/.local/ are for local development ONLY.

PostgreSQL YAML snippet (runtime role: ${owner}_${primary_role}):
Postgres:
  Address: 127.0.0.1:${pg_port}
  Database: ${owner}
  User: ${owner}_${primary_role}
  PasswordFile: deploy/dev/.local/secrets/${owner}_${primary_role}.password
  CAFile: deploy/dev/.local/certs/ca.crt
  MaxConns: 4

Run migrations (ensure no PG* environment variables are set):
DATA_ADDRESS=127.0.0.1:${pg_port} \\
  DATA_PASSWORD_FILE=deploy/dev/.local/secrets/${owner}_migrator.password \\
  DATA_CA_FILE=deploy/dev/.local/certs/ca.crt \\
  go run ${migrate_target}
EOF

  if [[ "$wrote_invitations_config" -eq 1 ]]; then
    cat <<EOF

Generated local invitations API config: deploy/dev/.local/invitations.yaml

Seed the local dev member after migrations:
bash deploy/dev/setup.sh seed-invitations

Start the local loopback OIDC issuer (writes 0600 Bearer token to deploy/dev/.local/secrets/invitations.token):
bash deploy/dev/setup.sh oidc

Start examples/invitations/cmd/api in another terminal:
go run ./examples/invitations/cmd/api -f deploy/dev/.local/invitations.yaml
EOF
  fi

  cat <<EOF

Optional local JetStream (mTLS on 127.0.0.1:${nats_port}):
docker compose -f deploy/dev/compose.yaml --profile messaging up -d --wait nats

Teardown (removes containers, volumes, and deploy/dev/.local/):
bash deploy/dev/setup.sh down
EOF
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
