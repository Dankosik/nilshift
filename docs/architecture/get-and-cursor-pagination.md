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

Configure cursor keys only in HTTP APIs serving protected lists. Separate settings keep RPC, workers, ordinary reads and other transports independent. Public lists can accept open positions if callers may start anywhere and ordering keys are safe to disclose.

Use paginated reads for sources returning visible rows up to a requested limit. Pass bound optional size and token unchanged. Supply default and maximum sizes, token lifetime, typed context and full row position extractor. Authorize and filter in the product query using optional start and exact fetch limit. Convert rows for publication only after success.

Keep the direct read for an open revision such as ticket history. A source with its own continuation, a bounded scan that can stop before filling the page, or a retained snapshot needs its own progress rule.

## Visibility and order

Booking uses one definition of “mine” for the list and the count. The caller must own the reservation, belong to the same office and currently have access to the room through an ordinary grant or management authority. A card also admits a manager who does not own the reservation. Opening a card always checks access again.

Deny missing membership at admission. Recheck admitted office and current grants in the page query. Membership loss before that read yields no rows. Later revocation can race the response. Another API instance can resume with equally current authorization data.

The product defines a total order. Booking starts with ascending reservation identifiers, which are unique and carry no promise of creation order. Where a leading value can repeat, a unique tie breaker completes the order. The query compares the full saved key using the same ordering rules as the result. It can resume after a deleted row without looking it up.

Filter and check visibility before limiting. Fetch one extra visible row to detect continuation. Resume after the last delivered key. Reading A, B and C for two returns A and B. Even if B disappears and D loses access, the next page can return C and E. This assumes full visible pages until exhaustion. Sources with separate scan limits or continuations own their progress rule.

## Continuation and recovery

Booking carries the optional page size and token in request headers. This keeps positions out of URLs. A URL alone cannot restore the position. A product requiring shareable links needs a single strict query binding that rejects malformed input before it can look like a first page.

Clients and intermediaries must preserve headers. A dropped token looks like a valid first request. Booking appends only IDs strictly advancing from the last accepted one. Repeated or backward pages preserve the old list and prompt restart. This catches repeated first pages on stable data. Changing data may yield only later IDs even on restart, so ordering cannot prove header delivery.

Supply typed operation, ordering, caller, office and normalized filters. The cursor authenticates that context and protects position and expiry with authenticated encryption. Booking exposes the last ID. Binding prevents silent skips after account or office switches. Choose one token limit fitting both contracts and test the largest valid position. Page size may vary. Exclude grants and credentials so renewal and permission changes apply next read. Authorize every request.

* A missing token starts a traversal. A successful response contains an array, even when empty. Absence of a continuation marks the end of that read.
* The client advances only after applying a complete page. After a lost reply it can submit the previous token again within its retry budget. The data may have changed.
* An expired, damaged or mismatched token has one distinct client error. On restart, replace the displayed list with the first complete page. Other input errors require correcting the request.
* Prepare the continuation before publishing success. A failure to issue it must surface as a server error. Keep tokens, keys and private query values out of diagnostics.

Distribute new read keys and compatible decoders to every serving instance before switching issuance. Retain the old readers until the last old token has expired, allowing for clock skew. Apply key usage limits across all issuers. During rollback, keep readers compatible with outstanding tokens or make the restart explicit. Disable client use before removing the route.

## Consistency limits

With stable data, permissions and keys, preserved tokens and each complete page applied once, forward traversal visits every row in order. Separate pages and counts observe different reads. Inserts behind the boundary may vanish. Moving rows can disappear or repeat. Exact exports need retained values or reproducible views with explicit authorization and retention. IDs and counts cannot restore deleted values.
