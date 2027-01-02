#!/usr/bin/env bash
set -euo pipefail

report=$(mktemp)
trap 'rm -f "$report"' EXIT

status=0
diagnostics=$(osv-scanner scan source --verbosity error --format json --output-file "$report" -r . 2>&1) || status=$?
if [[ -n $diagnostics ]]; then
  printf '%s\n' "$diagnostics" >&2
  cat "$report" >&2
  exit 1
fi
if ((status == 0)); then
  exit 0
fi

if [[ $status == 1 ]] && jq -se --arg manifest "$PWD/go.mod" --arg tests_manifest "$PWD/tests/go.mod" '
  def only: select(type == "array" and length == 1) | .[0];
  def allowed_result:
    select(.source == {path: $manifest, type: "lockfile"} or .source == {path: $tests_manifest, type: "lockfile"})
    | .packages | only
    | "go.opentelemetry.io/otel/exporters/otlp/otlptrace" as $module
    | "GHSA-fjhj-hvgg-j937" as $id
    | select(.package.ecosystem == "Go" and .package.name == $module and .package.version == "1.48.0")
    | select((.groups | only | .ids) == [$id])
    | .vulnerabilities | only
    | select(.id == $id and .modified == "2026-12-29T23:30:05.842783448Z")
    | [.affected[] | select(.package.ecosystem == "Go" and .package.name == $module)] | only
    | .database_specific.last_known_affected_version_range == "< 1.3.0"
      and .versions == null
      and .ranges == [{type: "SEMVER", events: [{introduced: "1.0.0-RC1"}]}];
  select(now < ("2027-01-13T00:00:00Z" | fromdateiso8601))
  | only | .results
  | select(type == "array" and length >= 1 and length <= 2)
  | select((map(.source.path) | unique | length) == length)
  | all(.[]; [allowed_result] == [true])
' "$report" >/dev/null; then
  echo 'OSV reported GHSA-fjhj-hvgg-j937 for otlptrace 1.48.0. The advisory limits the base module to versions below 1.3.0.'
  echo 'Temporary review expires 2027-01-13 UTC.'
  echo 'https://github.com/open-telemetry/opentelemetry-go/security/advisories/GHSA-fjhj-hvgg-j937'
else
  cat "$report" >&2
  exit "$status"
fi
