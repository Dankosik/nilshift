![nilshift](docs/assets/nilshift.svg)

[![Go version](https://img.shields.io/github/go-mod/go-version/Dankosik/nilshift?label=&logo=go&logoColor=white&labelColor=344257&color=087dbb)](go.mod) [![Pull request checks](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/ci.yml?event=pull_request&logo=github&label=PR%20checks&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/ci.yml?query=event%3Apull_request) [![Integration on main](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/integration.yml?branch=main&logo=githubactions&logoColor=white&label=integration&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/integration.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/Dankosik/nilshift?label=license&labelColor=344257&color=087f71)](LICENSE)

# Your first commit should be a feature

**nilshift is a composable backend platform for Go.** Bring your own framework or use the complete stack. You own the source and can change any layer.

[Create a repository](https://github.com/Dankosik/nilshift/generate) · [Build a service](docs/building-a-service.md) · [Explore the architecture](docs/architecture/README.md) · [Read the vision](docs/vision.md)

## Start with a feature

* **New service.** Give your agent the [service guide](docs/building-a-service.md) and describe one user action, who can perform it and what should happen after a lost reply. Start with the smallest runner that fits.
* **Existing application.** [Keep your server](docs/building-a-service.md#use-an-existing-server) and add one capability. For example, enqueue a job in your PostgreSQL transaction or let a command coordinate the whole write.

Consider a team invitation. Your service decides who may invite colleagues and who can still see an invitation. The [example](examples/README.md#retry-an-invitation) commits the invitation, a record of the result and an email job together. If the HTTP reply is lost, a direct Go call with the same authorized member, key and input recovers the original ID without scheduling another email.

Keep [one shared copy of the platform](docs/decisions/003-distribution.md) under your Go module path. Import only what each service needs.

| Need | Use |
| --- | --- |
| Stateless API | OpenAPI, standard Go HTTP handlers, probes and telemetry |
| Durable writes | PostgreSQL, migrations and receipts or domain keys |
| Restart-safe work | Jobs committed with business data |
| Independent services | Authenticated gRPC or [durable events](docs/architecture/messaging.md) via outbox and inbox |

## How the platform fits together

Write the [product operation](docs/building-a-service.md#define-the-operation-first) once. A host can call it from its own route or mount a complete Go handler. Both approaches have been exercised with Kratos. The host owns authentication, admission and shutdown. See [who owns each guarantee](docs/architecture/README.md) and [what we have verified so far](docs/roadmap.md).

[Run three examples](examples/README.md) to quote shipping, retry an invitation after a lost reply and handle redelivery in a separate audit service. `tests` covers cross-service contracts, failure recovery and adoption. `build` and `deploy` cover containers, provisioning, diagnostics and observability.

## Verify the checkout

Install the toolchain, then run `just tools` for generators. Run `just check` without Docker or `just test-integration` with disposable Docker dependencies. With mise shims, prefix integration commands with `mise exec --` to preserve pinned tools outside the checkout, e.g. `mise exec -- just test-integration-shard integration-other`.

## Further reading

* [Technology choices](docs/technology.md) · [Architecture decisions](docs/decisions/README.md) · [Distributed systems patterns](docs/patterns/README.md)
* [Operations and recovery](docs/operations/README.md) · [Security and deployment](SECURITY.md)
* [Contributing to nilshift](docs/development/contributing.md) · [MIT license](LICENSE)
