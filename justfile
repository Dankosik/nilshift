set default-list
set positional-arguments
set shell := ["bash", "-euo", "pipefail", "-c"]
tools_bin_env := env("TOOLS_BIN", "")
tools_bin := if tools_bin_env == "" { justfile_directory() / ".tools/bin" } else { absolute_path(tools_bin_env) }
export PATH := tools_bin + ":" + env("PATH")
export GOTOOLCHAIN := "local"
export GOWORK := "off"
export GOENV := "off"
export GOFLAGS := ""
export GORACE := env("GORACE", "atexit_sleep_ms=0")

tools:
    mkdir -p "{{ tools_bin }}"
    want="go$(awk '$1 == "go" {print $2}' go.mod)"; got="$(go env GOVERSION)"; [[ "$got" == "$want" ]] || { echo "Use Go $want from go.mod (got $got; run 'mise install')" >&2; exit 1; }
    GOBIN="{{ tools_bin }}" go -C dev/tools install -mod=readonly google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen

generate *surface:
    go run ./dev/generate generate "$@"

check-http api:
    go run ./dev/generate check http "$1"

check-proto api:
    go run ./dev/generate check proto "$1"

generate-typescript spec output:
    bash dev/typescript/run.sh "$1" "$2"

check-typescript:
    if [[ -d tests/integration/invitations/api ]]; then bash dev/typescript/run.sh; fi

fmt:
    golangci-lint fmt ./...
    if [[ -f tests/go.mod ]]; then (cd tests && golangci-lint fmt --config ../.golangci.yml ./... ./fixtures/probe/testdata/images ./integration/testdata/probe); fi
    taplo fmt
    git ls-files --cached --others --exclude-standard -z '*.sh' | xargs -0 shfmt -w -i 2 -ci --

lint-docs:
    GITLEAKS_CONFIG_TOML=extend.useDefault=true gitleaks dir --redact --ignore-gitleaks-allow --gitleaks-ignore-path /dev/null .
    git ls-files --cached --others --exclude-standard -z '*.md' | xargs -0 lychee --offline --include-fragments --no-progress --
    rumdl check .
    typos

lint-static: lint-docs
    just --fmt --unstable --check
    editorconfig-checker -disable-indentation
    if [[ -d .github/workflows ]]; then actionlint && zizmor --offline --persona=pedantic .github/workflows; fi
    git ls-files --cached --others --exclude-standard -z '*.sh' | xargs -0 shellcheck --enable=check-extra-masked-returns,check-set-e-suppressed,deprecate-which,require-double-brackets --
    git ls-files --cached --others --exclude-standard -z '*.sh' | xargs -0 shfmt -d -i 2 -ci --
    taplo check
    taplo fmt --check
    hadolint --failure-threshold style --disable-ignore-pragma build/Dockerfile
    promtool check rules deploy/observability/prometheus-rules.yaml
    promtool test rules deploy/observability/prometheus-rules-test.yaml
    go run ./dev/checkconfigs
    git ls-files --cached --others --exclude-standard -z -- '*.sql' ':!deploy/postgres.sql' | xargs -0 sqruff lint --
    if [[ -f buf.yaml ]]; then buf lint && buf format -d --exit-code; fi
    go mod tidy -diff
    go mod verify
    if [[ -f tests/go.mod ]]; then go -C tests mod tidy -diff && go -C tests mod verify; fi
    if [[ -f dev/tools/go.mod ]]; then go -C dev/tools mod tidy -diff && go -C dev/tools mod verify; fi

lint-go:
    golangci-lint config verify
    @diff=$(golangci-lint fmt --diff ./...); if [[ -n "$diff" ]]; then printf 'Run just fmt to format\n%s\n' "$diff" >&2; exit 1; fi
    @if [[ -f tests/go.mod ]]; then diff=$(cd tests && golangci-lint fmt --config ../.golangci.yml --diff ./... ./fixtures/probe/testdata/images ./integration/testdata/probe); if [[ -n "$diff" ]]; then printf 'Run just fmt to format\n%s\n' "$diff" >&2; exit 1; fi; fi
    golangci-lint run --allow-parallel-runners --timeout=6m --build-tags=integration,keycloak,typescript ./...
    if [[ -f tests/go.mod ]]; then (cd tests && golangci-lint run --config ../.golangci.yml --disable=gomoddirectives --allow-parallel-runners --timeout=6m --build-tags=integration,keycloak,typescript ./... ./fixtures/probe/testdata/images ./integration/testdata/probe); fi

lint: lint-static lint-go

boundaries:
    go run ./dev/checkboundaries

check-migrations:
    shopt -s nullglob; roots=(internal); for dir in */; do dir="${dir%/}"; case "$dir" in build|deploy|dev|docs|internal) ;; *) roots+=("$dir") ;; esac; done; bash dev/migrations.sh lint "${roots[@]}"
    if [[ -d examples/invitations/schema/migrations ]]; then bash dev/migrations.sh check examples/invitations/schema/migrations; fi
    if [[ -d examples/worker/schema/migrations ]]; then bash dev/migrations.sh check examples/worker/schema/migrations; fi

check-gen: boundaries check-migrations
    go run ./dev/generate check

build-linux:
    GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...
    if [[ -f tests/go.mod ]]; then GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go -C tests build ./...; fi

test:
    GOFLAGS=-race go run ./dev/checknoskip -- go test -race -count=1 ./...
    if [[ -f tests/go.mod ]]; then GOFLAGS=-race go run ./dev/checknoskip --dir tests -- go test -race -count=1 ./...; fi

# Review changed platform lines and packages with test-only changes.
mutate-diff base="origin/main":
    bash dev/mutate.sh diff "$1"

# Exercise one or more package directories and their subpackages.
mutate-pkg +directories:
    bash dev/mutate.sh package "$@"

# Replay one report ID. Add 'cross' to include dependent packages.
mutate-one id scope="local":
    bash dev/mutate.sh one "$1" "$2"

# Inspect the entire platform without Docker.
mutate-platform:
    bash dev/mutate.sh package internal/platform

test-integration:
    go mod tidy -diff
    if [[ -f tests/go.mod ]]; then go -C tests mod tidy -diff; fi
    go run ./dev/checknoskip -- go test -race -count=1 -p=2 -parallel=1 -tags=integration -timeout=20m ./...
    if [[ -f tests/go.mod ]]; then go run ./dev/checknoskip --dir tests -- go test -race -count=1 -p=2 -parallel=1 -tags=integration -timeout=20m ./...; fi

test-integration-shard shard:
    go mod download
    go -C tests mod download
    go mod tidy -diff
    go -C tests mod tidy -diff
    go run ./dev/checknoskip --shard "$1" -- go test -race -count=1 -p=2 -tags=integration -timeout=15m

test-keycloak:
    go run ./dev/checknoskip --dir tests -- go test -race -count=1 -tags=keycloak -timeout=5m ./authentication/keycloak

audit:
    go tool -modfile=dev/tools/go.mod govulncheck -tags=integration,keycloak,typescript ./...
    if [[ -f tests/go.mod ]]; then go -C tests tool -modfile=../dev/tools/go.mod govulncheck -tags=integration,keycloak,typescript ./...; fi
    go -C dev/tools list tool | xargs go -C dev/tools tool govulncheck
    bash dev/audit-osv.sh

[parallel]
check: test lint _build

_build: check-gen build-linux
    go build ./...
    if [[ -f tests/go.mod ]]; then go -C tests build ./...; fi
