#!/usr/bin/env bash
set -euo pipefail

# Reference entrypoint for PaaS platforms (Cloud Run, Fly.io, Render, Railway)
# that deliver configuration and secrets through environment variables instead
# of mounted files. Renders 0600 secret files and strict YAML into a private
# 0700 runtime directory, clears ambient PG*/OTEL_EXPORTER_OTLP_* and source
# secret variables, then execs the service binary with -f.
#
# Note: build/Dockerfile uses gcr.io/distroless/static-debian13:nonroot, which
# ships neither bash nor mktemp. Adopting this script requires a runtime base
# image with bash (or replacing it with a small static Go wrapper binary).
#
# Customize the rendered YAML schema to match your service's Config struct.

umask 077

: "${APP_BIN:=/app}"
: "${APP_LISTEN_ON:?APP_LISTEN_ON is required (for example 0.0.0.0:8443)}"
: "${APP_TLS_CERT_PEM:?APP_TLS_CERT_PEM is required}"
: "${APP_TLS_KEY_PEM:?APP_TLS_KEY_PEM is required}"
: "${APP_PG_ADDRESS:?APP_PG_ADDRESS is required}"
: "${APP_PG_DATABASE:?APP_PG_DATABASE is required}"
: "${APP_PG_USER:?APP_PG_USER is required}"
: "${APP_PG_PASSWORD:?APP_PG_PASSWORD is required}"
: "${APP_PG_CA_PEM:?APP_PG_CA_PEM is required}"

yaml_kv() {
  local indent="$1"
  local key="$2"
  local name="$3"
  local value="$4"
  if [[ "$value" == *$'\n'* || "$value" == *$'\r'* ]]; then
    printf '%s must not contain line breaks\n' "$name" >&2
    exit 1
  fi
  printf "%s%s: '%s'\n" "$indent" "$key" "${value//\'/\'\'}"
}

validate_uint() {
  local name="$1"
  local value="$2"
  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    printf '%s must be a non-negative integer\n' "$name" >&2
    exit 1
  fi
}

timeout_millis="${APP_TIMEOUT_MILLIS:-2000}"
shutdown_wait_millis="${APP_SHUTDOWN_WAIT_MILLIS:-5000}"
max_bytes="${APP_MAX_BYTES:-4096}"
max_concurrent="${APP_MAX_CONCURRENT:-32}"
pg_max_conns="${APP_PG_MAX_CONNS:-8}"

validate_uint APP_TIMEOUT_MILLIS "$timeout_millis"
validate_uint APP_SHUTDOWN_WAIT_MILLIS "$shutdown_wait_millis"
validate_uint APP_MAX_BYTES "$max_bytes"
validate_uint APP_MAX_CONCURRENT "$max_concurrent"
validate_uint APP_PG_MAX_CONNS "$pg_max_conns"

runtime_dir=$(mktemp -d "${TMPDIR:-/tmp}/nilshift-runtime.XXXXXX")
chmod 0700 "$runtime_dir"

write_secret() {
  local path="$1"
  local value="$2"
  if [[ "$value" == *$'\n' ]]; then
    printf '%s' "$value" >"$path"
  else
    printf '%s\n' "$value" >"$path"
  fi
  chmod 0600 "$path"
}

write_secret "$runtime_dir/server.crt" "$APP_TLS_CERT_PEM"
write_secret "$runtime_dir/server.key" "$APP_TLS_KEY_PEM"
write_secret "$runtime_dir/pg.password" "$APP_PG_PASSWORD"
write_secret "$runtime_dir/pg-ca.crt" "$APP_PG_CA_PEM"

cfg="$runtime_dir/config.yaml"
{
  yaml_kv "" ListenOn APP_LISTEN_ON "$APP_LISTEN_ON"
  printf 'TimeoutMillis: %s\n' "$timeout_millis"
  printf 'ShutdownWaitMillis: %s\n' "$shutdown_wait_millis"
  printf 'MaxBytes: %s\n' "$max_bytes"
  printf 'MaxConcurrent: %s\n' "$max_concurrent"
  printf 'TLS:\n'
  yaml_kv "  " CertFile TMPDIR "$runtime_dir/server.crt"
  yaml_kv "  " KeyFile TMPDIR "$runtime_dir/server.key"
  printf 'Postgres:\n'
  yaml_kv "  " Address APP_PG_ADDRESS "$APP_PG_ADDRESS"
  yaml_kv "  " Database APP_PG_DATABASE "$APP_PG_DATABASE"
  yaml_kv "  " User APP_PG_USER "$APP_PG_USER"
  yaml_kv "  " PasswordFile TMPDIR "$runtime_dir/pg.password"
  yaml_kv "  " CAFile TMPDIR "$runtime_dir/pg-ca.crt"
  printf '  MaxConns: %s\n' "$pg_max_conns"
} >"$cfg"
chmod 0600 "$cfg"

unset APP_TLS_CERT_PEM APP_TLS_KEY_PEM APP_PG_PASSWORD APP_PG_CA_PEM
for var in $(compgen -v PG || true) $(compgen -v OTEL_EXPORTER_OTLP_ || true); do
  unset "$var"
done

exec "$APP_BIN" -f "$cfg" "$@"
