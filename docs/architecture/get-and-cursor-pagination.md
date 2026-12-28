# Resource reads and cursor pagination

[Architecture](README.md) · [Contract ownership](../decisions/004-contracts.md) · [Cursor pagination study](../patterns/research/cursor-pagination.md)

An employee can page through their own reservations and open a reservation independently. Each page reflects the rows the employee may see when that page is read. A manager can open a reservation made by someone else without adding it to the manager's list or count.

## Ownership

Keep resource reads as direct HTTP handlers. The existing assembly authenticates the caller and checks the operation policy before binding protected inputs. Each entry point binds a value once. A generated handler can check the canonical form of an already bound identifier. A browser handler parses the identifier itself. Both can call the same product read.

Keep input rules with the operation. Reads that all reject a body, a query string and an idempotency key may share that check when it simplifies their handlers. Each product decides when a denial hides a resource and when to return response headers such as a polling delay. Those decisions stay visible in direct handlers.

| Owner | Responsibility |
| --- | --- |
| Independent cursor component | Authenticate the supplied context, protect the position, enforce the product's encoded size limit on issue and resume, enforce expiry and support key rotation |
| HTTP assembly | Apply the route policy, request budget and response conventions. Check the original query for malformed, unknown, repeated or empty values on reads with optional single-value parameters |
| Paginated read | Validate the page request, open the continuation, request one extra visible row and prepare the next token before returning a successful page |
| Product | Define visibility, order, filters, context, query, page size, token lifetime, transport limits and client recovery |

Only processes serving protected lists configure cursor keys. Give the HTTP API its own configuration so an RPC process can start with its existing settings and no cursor keys. Wire the capability at the API boundary to keep ordinary reads, workers and other transports independent of it. A public list can accept an open position when callers may choose any starting point and the ordering key is safe to disclose.

Use the paginated read when a source can return the next visible rows up to a requested limit. Pass the bound optional size and token through unchanged. Supply the default and maximum size, token lifetime, typed context and a function that extracts the full position from a row. The product query receives an optional starting position and the exact fetch limit. Finish authorization and filtering in that query. Convert the returned rows to the public representation only after the read succeeds.

Keep the direct read for an open revision such as ticket history. A source with its own continuation, a bounded scan that can stop before filling the page, or a retained snapshot needs its own progress rule.

## Visibility and order

Booking uses one definition of “mine” for the list and the count. The caller must own the reservation, belong to the same office and currently have access to the room through an ordinary grant or management authority. A card also admits a manager who does not own the reservation. Opening a card always checks access again.

A missing membership at admission denies the operation. The page query checks the admitted office and current grants again in the same database read as the rows. If the membership disappears between admission and that read, no rows match. A revocation committed after the read begins can still race with the response. Another API instance can resume the same traversal if it reads equally current authorization data.

The product defines a total order. Booking starts with ascending reservation identifiers, which are unique and carry no promise of creation order. Where a leading value can repeat, a unique tie breaker completes the order. The query compares the full saved key using the same ordering rules as the result. It can resume after a deleted row without looking it up.

Apply visibility and filters before the page limit. Fetch one additional visible row to decide whether to offer a continuation. Save the key of the last row delivered. For example, when a page of two reads A, B and C, the caller sees A and B and resumes after B. If B is deleted and access to D is withdrawn, the next page can still return C and E. This rule assumes that the source can supply the requested visible rows until exhausted. A source with its own continuation or a separate scan limit owns its progress rule.

## Continuation and recovery

Booking carries the optional page size and token in request headers. This keeps positions out of URLs. A URL alone cannot restore the position. A product requiring shareable links needs a single strict query binding that rejects malformed input before it can look like a first page.

Continuation depends on clients and intermediaries preserving the headers. If an intermediary drops the token, the server sees a valid first request. Before appending a continuation, the Booking client checks that the returned identifiers advance strictly from the last accepted identifier. On a repeated or backward page it keeps the previous list and offers a restart. This catches a repeated first page on an unchanged set. With changing data, even an unexpected first page can contain only later identifiers, so the order check cannot prove header delivery.

The product supplies a typed context covering the operation, ordering semantics, caller, office and normalized filters. The cursor component authenticates that context and protects the position and expiry with authenticated encryption. Booking already shows the last identifier to the caller. Binding the continuation prevents a client from silently skipping the start of a different account's or office's list after a switch. The product chooses one limit that fits both request and response contracts and verifies that the largest valid position fits. Page size can change. Room grants and credentials stay outside the token so renewed credentials work and changed permissions take effect on the next read. Every request must establish its own authority.

* A missing token starts a traversal. A successful response contains an array, even when empty. Absence of a continuation marks the end of that read.
* The client advances only after applying a complete page. After a lost reply it can submit the previous token again within its retry budget. The data may have changed.
* An expired, damaged or mismatched token has one distinct client error. On restart, replace the displayed list with the first complete page. Other input errors require correcting the request.
* Prepare the continuation before publishing success. A failure to issue it must surface as a server error. Keep tokens, keys and private query values out of diagnostics.

Distribute new read keys and compatible decoders to every serving instance before switching issuance. Retain the old readers until the last old token has expired, allowing for clock skew. Apply key usage limits across all issuers. During rollback, keep readers compatible with outstanding tokens or make the restart explicit. Disable client use before removing the route.

## Consistency limits

With stable data, permissions and keys, a forward traversal that preserves the token and applies each complete page once visits every row in order. Separate pages and counts observe separate reads. New rows behind the boundary can be missed, and a row that moves across it can appear twice or disappear. An exact export needs retained values or a reproducible view with an explicit authorization and retention policy. Saving identifiers or comparing counts cannot recover deleted values.
