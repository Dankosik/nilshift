#!/usr/bin/env bash
set -euo pipefail

if report=$(osv-scanner scan source --format json -r .); then
  exit 0
else
  status=$?
fi

if [[ $status == 1 ]] && jq -se --arg manifest "$PWD/go.mod" '
  def only: select(type == "array" and length == 1) | .[0];
  only | .results | only
  | select(.source == {path: $manifest, type: "lockfile"})
  | .packages | only
  | "go.opentelemetry.io/otel/exporters/otlp/otlptrace" as $module
  | "GHSA-fjhj-hvgg-j937" as $id
  | select(.package.ecosystem == "Go" and .package.name == $module and .package.version == "1.48.0")
  | select((.groups | only | .ids) == [$id])
  | .vulnerabilities | only
  | select(.id == $id and .modified == "2026-12-29T23:30:05.842783448Z")
  | [.affected[] | select(.package.ecosystem == "Go" and .package.name == $module)] | only
  | .database_specific.last_known_affected_version_range == "< 1.3.0"
    and .ranges == [{type: "SEMVER", events: [{introduced: "1.0.0-RC1"}]}]
' <<<"$report" >/dev/null; then
  echo 'OSV reported GHSA-fjhj-hvgg-j937 for otlptrace 1.48.0. The advisory limits the base module to versions below 1.3.0.'
  echo 'https://github.com/open-telemetry/opentelemetry-go/security/advisories/GHSA-fjhj-hvgg-j937'
else
  printf '%s\n' "$report" >&2
  exit "$status"
fi
