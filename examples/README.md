# What does nilshift handle for you?

Run from the module root. Each example shows one product decision and the guarantee it gets from the platform. For a new service or an existing host, start with the [service guide](../docs/building-a-service.md).

| Question | Open | Local dependencies |
| --- | --- | --- |
| How little code does a public endpoint need? | [Shipping quote](#quote-shipping) | Go |
| Can I recover a lost HTTP reply from Go without queuing a second email? | [Team invitations](#retry-an-invitation) | Go and Docker |
| What if the broker misses an acknowledgement? | [Order audit](#receive-an-event-twice) | Go, Docker and nats-server |
| How does a background worker execute durable jobs safely across lost commit replies? | [Inventory hold worker](#release-an-inventory-hold) | Go and Docker |
| How does a unary gRPC peer authenticate callers and reject unauthorized peers? | [Pricing peer](#quote-over-mutual-tls-grpc) | Go |

## Quote shipping

```sh
go run ./examples/http/cmd/api
```

In another terminal, try a valid parcel and a parcel with an unknown field.

```sh
curl -i -H 'Content-Type: application/json' --data '{"grams":1001}' http://127.0.0.1:8082/v1/shipping
curl -i -H 'Content-Type: application/json' --data '{"grams":1001,"discount":10}' http://127.0.0.1:8082/v1/shipping
```

The first kilo costs 500 US cents. Each additional started kilo costs 100 cents.
Expect 600 cents for 1001 grams and a 400 problem for the unknown field.
The service owns the tariff and accepts 1 through 30000 grams.
The platform handles request limits, JSON decoding, errors and process lifetime.

## Retry an invitation

```sh
go test -count=1 -v -tags=integration ./examples/invitations/integration
```

Create an invitation over HTTP and lose the reply after commit. A direct Go call can recover the saved ID.
The reverse works too. Create directly and repeat over HTTP. The compact API marks the replay in its response.
For each key PostgreSQL holds one invitation, one receipt, one delivery and one queued email job.
Changing the address yields 422 while authorized. Revocation yields 403.
A failed enqueue rolls back the whole operation.

The service chooses who may invite colleagues at example.test, what counts as the same request
and who can retrieve a result. The receipt command elects a single writer and commits the work together.
The exercise uses a temporary issuer and database. It stops at durable enqueue. No mail is sent.

The [full invitation service](../docs/roadmap.md#what-works-today) also supports reading the invitation and deliberately sending it again.
That [new action](../docs/building-a-service.md#distinguish-replay-repair-and-a-new-request) requires its own permission check, key and quota.

## Receive an event twice

```sh
go test -count=1 -v -tags=integration ./examples/audit/integration
```

One order draft reaches the audit consumer twice. The first delivery commits without an ACK.
JetStream delivers the same message again. The subscriber acknowledges it and the audit table
still has one row. The service defines the event and writes the row. The inbox records the
event and the local effect in the same transaction for that logical consumer.

## Release an inventory hold

```sh
go test -count=1 ./examples/worker/...
go test -count=1 -v -tags=integration ./examples/worker/integration
```

Placing an inventory hold writes the hold row and enqueues a River release job in the same
PostgreSQL transaction. A failed enqueue rolls back the hold row too. The background worker
claims the job, releases eligible holds once, and cancels captured or missing holds without side
effects. When a `COMMIT` reply drops after PostgreSQL commits both rows, the worker confirms the
committed release state instead of running the effect twice, then drains cleanly on cancellation.

The service defines the hold schema, least-privilege roles, transition rules, and commit
confirmation check. The platform handles River startup checks, attempt fencing, uncertain-commit
reconciliation, and graceful shutdown.

## Quote over mutual TLS gRPC

```sh
go test -count=1 -v ./examples/rpc/...
```

A disposable CA issues certificates for the pricing server and three peers. Allowed peer
`checkout.test` calls the unary `Quote` RPC over mutual TLS 1.3 and receives the monthly price.
Peers without a method grant receive `PermissionDenied`, unlisted peers fail closed at the TLS
handshake, and invalid requests return `InvalidArgument` without echoing internal details. The
`grpc.health.v1` probe reports `SERVING` for allowed peers and withdraws immediately during
shutdown drain.

The service owns the plain Go pricing calculation, Protobuf contract, and per-peer method policy.
The platform handles mutual TLS 1.3 verification, concurrency and deadline limits, error scrubbing,
health probes, and process lifetime.

All database exercises use disposable databases. Their schemas are for new instances only.
