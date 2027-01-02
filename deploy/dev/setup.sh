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

tmp_dir=""
cleanup() {
  if [[ -n "$tmp_dir" && -d "$tmp_dir" ]]; then
    rm -rf "$tmp_dir"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage:
  bash deploy/dev/setup.sh [owner [roles]]
  bash deploy/dev/setup.sh down | --down | teardown

Local loopback development setup ONLY. Never use generated certs or credentials
outside your local workstation.

Defaults:
  owner  invitations (must match ^[a-z][a-z0-9]{0,30}$)
  roles  app,worker  (allowed: app, worker, app,worker, app,worker,webhook)
EOF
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
  if [[ ! -f "$certs_dir/ca.crt" || ! -f "$certs_dir/ca.key" ]]; then
    generate_ca
    regenerated_ca=1
  fi

  local leaf
  for leaf in \
    "postgres|localhost|serverAuth|DNS:localhost,IP:127.0.0.1" \
    "server|localhost|serverAuth|DNS:localhost,IP:127.0.0.1" \
    "nats-server|localhost|serverAuth|DNS:localhost,IP:127.0.0.1" \
    "nats-client|local_dev|clientAuth|"; do
    local name cn eku san
    IFS='|' read -r name cn eku san <<<"$leaf"
    if [[ "$regenerated_ca" -eq 1 || ! -f "$certs_dir/${name}.crt" || ! -f "$certs_dir/${name}.key" ]]; then
      issue_leaf_cert "$name" "$cn" "$eku" "$san"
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

main() {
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

  docker compose -f "$compose_file" up -d --wait postgres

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
  Address: 127.0.0.1:5432
  Database: ${owner}
  User: ${owner}_${primary_role}
  PasswordFile: deploy/dev/.local/secrets/${owner}_${primary_role}.password
  CAFile: deploy/dev/.local/certs/ca.crt
  MaxConns: 4

Run migrations (ensure no PG* environment variables are set):
DATA_ADDRESS=127.0.0.1:5432 \\
  DATA_PASSWORD_FILE=deploy/dev/.local/secrets/${owner}_migrator.password \\
  DATA_CA_FILE=deploy/dev/.local/certs/ca.crt \\
  go run ${migrate_target}

Optional local JetStream (mTLS on 127.0.0.1:4222):
docker compose -f deploy/dev/compose.yaml --profile messaging up -d --wait nats

Teardown (removes containers, volumes, and deploy/dev/.local/):
bash deploy/dev/setup.sh down
EOF
}

main "$@"
