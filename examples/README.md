# What does nilshift handle for you?

Run from the module root. Each example shows one product decision and the guarantee it gets from the platform. For a new service or an existing host, start with the [service guide](../docs/building-a-service.md).

| Question | Open | Local dependencies |
| --- | --- | --- |
| How little code does a public endpoint need? | [Shipping quote](#quote-shipping) | Go |
| Can I recover a lost HTTP reply from Go without queuing a second email? | [Team invitations](#retry-an-invitation) | Go and Docker |
| What if the broker misses an acknowledgement? | [Order audit](#receive-an-event-twice) | Go, Docker and nats-server |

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

Both database exercises use disposable databases. Their schemas are for new instances only.
