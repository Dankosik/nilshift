![nilshift](docs/assets/nilshift.svg)

[![Go version](https://img.shields.io/github/go-mod/go-version/Dankosik/nilshift?label=&logo=go&logoColor=white&labelColor=344257&color=087dbb)](go.mod) [![Pull request checks](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/ci.yml?event=pull_request&logo=github&label=PR%20checks&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/ci.yml?query=event%3Apull_request) [![Integration on main](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/integration.yml?branch=main&logo=githubactions&logoColor=white&label=integration&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/integration.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/Dankosik/nilshift?label=license&labelColor=344257&color=087f71)](LICENSE)

# Your first commit should be a feature

nilshift is a Go backend framework for developers and coding agents. Copy it once, own the source and import only what each service needs. You can change any layer.

[Create a repository](https://github.com/Dankosik/nilshift/generate) · [Build a service](docs/building-a-service.md) · [Explore the architecture](docs/architecture/README.md) · [Read the vision](docs/vision.md)

## Start with a feature

For team invitations, you decide who can invite colleagues, when invitations expire and what retries return. nilshift handles HTTP, identity checks, PostgreSQL transactions and durable jobs. Save the invitation and queue its email atomically without a broker.

Put [one shared copy of the platform](docs/decisions/003-distribution.md) under your Go module path. Give your coding agent the [assembly guide](docs/building-a-service.md) and describe the first user action, permissions and recovery after a lost reply.

| What you need | What to use |
| --- | --- |
| A stateless API | OpenAPI, standard Go HTTP handlers, health checks, and telemetry |
| A service with durable writes | PostgreSQL, explicit migrations, and idempotency receipts or domain keys |
| Work that must survive a restart | Transactional jobs in the same database as the business change |
| Independent services | Authenticated gRPC calls or [durable events](docs/architecture/messaging.md) with an outbox and inbox |

## How the framework fits together

Start with the **assembly layer** for common workflows, startup, readiness and shutdown. Use **individual components** directly for custom endpoints. Both use standard Go handlers, contexts, transactions and clients.

The platform lives in `internal/platform`. Services in `examples` and suites in `tests` verify integration. Use `build` and `deploy` for containers, provisioning, diagnostics and observability.

## Verify the checkout

Install the repository toolchain. Run `just check` without Docker or `just test-integration` with Docker and disposable dependencies.

With mise shims, use `mise exec -- just test-integration` or `mise exec -- just test-integration-shard examples-other` so isolated processes outside the checkout inherit pinned tools on PATH.

## Further reading

* [Technology choices](docs/technology.md) · [Architecture decisions](docs/decisions/README.md) · [Distributed systems patterns](docs/patterns/README.md)
* [Operations and recovery](docs/operations/README.md) · [Security and deployment](SECURITY.md)
* [Contributing to nilshift](docs/development/contributing.md) · [MIT license](LICENSE)
