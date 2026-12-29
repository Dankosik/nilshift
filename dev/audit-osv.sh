#!/usr/bin/env bash
set -euo pipefail

report=$(mktemp)
trap 'rm -f "$report"' EXIT

status=0
diagnostics=$(osv-scanner scan source -r --verbosity error --format json --output-file "$report" . 2>&1) || status=$?
if [[ -n $diagnostics ]]; then
  printf '%s\n' "$diagnostics" >&2
elif ((status == 0)); then
  exit 0
elif ((status == 1)) && jq -se --arg manifest "$PWD/go.mod" -f dev/otel-advisory.jq "$report" >/dev/null; then
  echo "OSV reported GHSA-fjhj-hvgg-j937 for otlptrace 1.48.0. The advisory limits the base module to <1.3.0."
  echo "Temporary review expires 2027-01-13 UTC. https://github.com/advisories/GHSA-fjhj-hvgg-j937"
  exit 0
fi

cat "$report" >&2
if ((status == 0)); then
  exit 1
fi
exit "$status"
