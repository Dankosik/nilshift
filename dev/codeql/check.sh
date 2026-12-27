#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
export GOWORK=off
module=$(go list -m -f '{{.Path}}')
scratch=$(mktemp -d)
trap 'rm -r -- "$scratch"' EXIT

mkdir "$scratch/model"
cp dev/codeql/qlpack.yml "$scratch/model/"
jq --arg module "$module" '
  .extensions[].data[][0] |= (if startswith("./") then $module + .[1:] else . end)
' dev/codeql/credentials.model.json >"$scratch/model/credentials.model.json"

codeql database create "$scratch/db" --language=go --build-mode=autobuild
codeql database analyze "$scratch/db" \
  codeql/go-queries:Security/CWE-312/CleartextLogging.ql \
  codeql/go-queries:Security/CWE-117/LogInjection.ql \
  --additional-packs="$scratch/model" --model-packs=nilshift/credentials \
  --threat-model=nilshift-credential --rerun \
  --format=sarifv2.1.0 --output="$scratch/logs.sarif"

jq -r '.runs[].results[] | .ruleId as $rule | .locations[0].physicalLocation |
  "\($rule) \(.artifactLocation.uri):\(.region.startLine)"' "$scratch/logs.sarif"
jq -e '(.runs | length > 0) and all(.runs[];
  .invocations[0].executionSuccessful and .results == [])' "$scratch/logs.sarif" >/dev/null
