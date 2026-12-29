![nilshift](docs/assets/nilshift.svg)

[![Go version](https://img.shields.io/github/go-mod/go-version/Dankosik/nilshift?label=&logo=go&logoColor=white&labelColor=344257&color=087dbb)](go.mod) [![Pull request checks](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/ci.yml?event=pull_request&logo=github&label=PR%20checks&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/ci.yml?query=event%3Apull_request) [![Integration on main](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/integration.yml?branch=main&logo=githubactions&logoColor=white&label=integration&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/integration.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/Dankosik/nilshift?label=license&labelColor=344257&color=087f71)](LICENSE)

# Your first commit should be a feature

nilshift is a Go backend framework for developers and coding agents. You own the source and can change any layer.

[Create a repository](https://github.com/Dankosik/nilshift/generate) · [Build a service](docs/building-a-service.md) · [Explore the architecture](docs/architecture/README.md) · [Read the vision](docs/vision.md)

## Start with a feature

Give your agent the [assembly guide](docs/building-a-service.md) and describe the first action, permissions and lost-reply recovery. For team invitations, decide who can invite colleagues, when invitations expire and what retries return. nilshift verifies identity and saves invitations with email jobs in one broker-free transaction.

Keep [one shared copy of the platform](docs/decisions/003-distribution.md) under your Go module path. Import only what each service needs.

| Need | Use |
| --- | --- |
| Stateless API | OpenAPI, standard Go HTTP handlers, probes and telemetry |
| Durable writes | PostgreSQL, migrations and receipts or domain keys |
| Restart-safe work | Jobs committed with business data |
| Independent services | Authenticated gRPC or [durable events](docs/architecture/messaging.md) via outbox and inbox |

## How the framework fits together

Start with `internal/platform` assembly for standard workflows, startup, readiness and shutdown. Use components directly for custom endpoints. Both expose Go handlers, contexts, transactions and clients.

[Run three examples](examples/README.md) to quote shipping, retry an invitation after a lost reply and handle redelivery in a separate audit service. `tests` covers cross-service contracts, failure recovery and adoption. `build` and `deploy` cover containers, provisioning, diagnostics and observability.

## Verify the checkout

Install the toolchain, then run `just tools` for generators. Run `just check` without Docker or `just test-integration` with disposable Docker dependencies. With mise shims, prefix integration commands with `mise exec --` to preserve pinned tools outside the checkout, e.g. `mise exec -- just test-integration-shard integration-other`.

## Further reading

* [Technology choices](docs/technology.md) · [Architecture decisions](docs/decisions/README.md) · [Distributed systems patterns](docs/patterns/README.md)
* [Operations and recovery](docs/operations/README.md) · [Security and deployment](SECURITY.md)
* [Contributing to nilshift](docs/development/contributing.md) · [MIT license](LICENSE)
