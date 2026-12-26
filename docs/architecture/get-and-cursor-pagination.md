# Resource reads and cursor pagination

[Architecture](README.md) · [Contract ownership](../decisions/004-contracts.md) · [Cursor pagination study](../patterns/research/cursor-pagination.md)

**Target design.** An employee can page through their own reservations and open a reservation independently. Each page reflects the rows the employee may see when that page is read. A manager can open a reservation made by someone else without adding it to the manager's list or count.

## Ownership

Keep resource reads as direct HTTP handlers. The existing assembly authenticates the caller and checks the operation policy before binding protected inputs. Each entry point binds a value once. A generated handler can check the canonical form of an already bound identifier. A browser handler parses the identifier itself. Both can call the same product read.

Share the rejection of a body, a query string and an idempotency key only across operations that prohibit all three. Other reads keep their own input rules. Products decide when a denial hides the existence of a resource and when to return response headers such as a polling delay. A generic read runner would have to delegate each of those decisions back to the product.

| Owner | Responsibility |
| --- | --- |
| Independent cursor component | Protect the position and its context, bound decoding, enforce expiry and support key rotation |
| Existing assembly | Apply the route policy, request budget and response conventions |
| Product | Define the visible set, order, filters, page size, query, public representation and client recovery |

Only processes serving protected lists configure cursor keys. Wire the capability at the API boundary so a shared handler or storage package does not pull it into ordinary reads, workers or other transports. A public list can accept an open position when callers may choose any starting point and the ordering key is safe to disclose.

## Visibility and order

Booking uses one definition of “mine” for the list and the count. The caller must own the reservation, belong to the same office and currently have access to the room through an ordinary grant or management authority. A card also admits a manager who does not own the reservation. Opening a card always checks access again.

A missing membership at admission denies the operation. The page query checks the admitted office and current grants again in the same database read as the rows. If the membership disappears between admission and that read, no rows match. A revocation committed after the read begins can still race with the response. Another API instance can resume the same traversal if it reads equally current authorization data.

The product defines a total order. Booking starts with ascending reservation identifiers, which are unique and carry no promise of creation order. Where a leading value can repeat, a unique tie breaker completes the order. The query compares the full saved key using the same ordering rules as the result. It can resume after a deleted row without looking it up.

Apply visibility and filters before the page limit. Fetch one additional visible row to decide whether to offer a continuation. Save the key of the last row delivered. For example, when a page of two reads A, B and C, the caller sees A and B and resumes after B. If B is deleted and access to D is withdrawn, the next page can still return C and E. This rule assumes that the source can supply the requested visible rows until exhausted. A source with its own continuation or a separate scan limit owns its progress rule.

## Continuation and recovery

Booking carries the optional page size and token in request headers. This keeps positions out of URLs and lets the existing binding distinguish a missing token from an invalid value. Clients and intermediaries must preserve both headers. The trade-off is that a URL alone cannot restore the position. A product requiring shareable links needs a single strict query binding that rejects malformed input before it can look like a first page.

The token authenticates the operation, ordering semantics, caller, office and normalized filters. It protects the position and expiry with authenticated encryption. Page size can change. Room grants and credentials stay outside the token so renewed credentials work and changed permissions take effect on the next read. Every request must establish its own authority.

* A missing token starts a traversal. A successful response contains an array, even when empty. Absence of a continuation marks the end of that read.
* The client advances only after applying a complete page. After a lost reply it can submit the previous token again within its retry budget. The data may have changed.
* An expired, damaged or mismatched token has one distinct client error. Restart by replacing the displayed list. Never append an unexpected first page. Other input errors require correcting the request.
* Prepare the continuation before publishing success. A failure to issue it must surface as a server error. Keep tokens, keys and private query values out of diagnostics.

Distribute new read keys and compatible decoders to every serving instance before switching issuance. Retain the old readers until the last old token has expired, allowing for clock skew. Apply key usage limits across all issuers. During rollback, keep readers compatible with outstanding tokens or make the restart explicit. Disable client use before removing the route.

## Consistency limits

A fixed set with stable permissions and keys can be traversed exactly once in order. Separate pages and counts observe separate reads. New rows behind the boundary can be missed, and a row that moves across it can appear twice or disappear. An exact export needs retained values or a reproducible view with an explicit authorization and retention policy. Saving identifiers or comparing counts cannot recover deleted values.
