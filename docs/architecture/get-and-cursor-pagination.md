# Resource reads and cursor pagination

[Architecture](README.md) · [Contract ownership](../decisions/004-contracts.md) · [Cursor pagination study](../patterns/research/cursor-pagination.md)

Booking lists employees' own visible reservations. Managers can open others' reservations without adding them to their list or count.

## Ownership

Keep the product read callable directly from Go. For HTTP, authenticate and apply policy before binding protected inputs once. Generated handlers check canonical bound IDs. Browser handlers parse IDs. Both use the same product read. Share rejection of bodies, queries and idempotency keys where useful. Keep concealment and headers such as polling delays explicit.

| Owner | Responsibility |
| --- | --- |
| HTTP | Route policy, budget and responses. Reject malformed, unknown, repeated or empty optional single-value query parameters before using bindings |
| Cursor | Authenticate context, protect position, enforce size at issuance and resume, check token expiry and support key rotation |
| Paginated read | Validate size and token before loading rows. Distinguish invalid request parameters from an invalid cursor. Leave HTTP error mapping to the handler. Fetch one extra visible row and prepare the next token before success |
| Product | Visibility, filters, order, typed context, query, position extractor, default and maximum sizes, lifetime, transport limits and recovery |

Configure cursor keys only on protected list APIs. RPC, workers and ordinary reads stay independent. Public lists may accept arbitrary starts with disclosable keys. Read open revisions such as ticket history directly.

Use paginated reads for sources filling visible pages until exhausted. Authorize and filter in the query using optional start and exact limit. Convert rows only after success. Bounded scans, retained snapshots and sources with continuations own their progress rules.

## Visibility and order

Booking lists and counts require ownership, same-office membership and current room access by grant or management authority. Cards recheck access and waive ownership for managers.

Deny missing membership at admission. Recheck office and grants with page rows. Intervening revocation yields no rows. Later revocation can race replies. Resume only on replicas with equally current authorization.

Bind the cursor policy and loader to the same query type at startup. Pass one authorized query per page so its caller and filters select both the continuation and the visible rows. Validate the page bounds before serving. Use one total order for results and full-key comparison. Booking sorts by unique ascending reservation IDs without implying creation order. Add unique tie breakers for repeated values.

Filter before limiting. For two results fetch A, B and C. Return A and B and resume after B's saved key without looking it up. Even if B disappears and D loses access, the next page can return C and E.

## Continuation and recovery

Booking sends optional size and token in headers. URLs alone cannot resume. Shareable links need strict single query binding that rejects malformed input before first-page fallback.

* **Bind.** Authenticate operation, order, caller, office and normalized filters. Encrypt and authenticate position and expiry even though Booking exposes IDs. This prevents skips after account or office switches. Allow size changes. Exclude credentials and grants. Reauthorize each request.
* **Issue.** Test the largest position against one limit for both contracts. Return an array even when empty. Issue continuation before success or report server error. Omission ends that read. Exclude tokens, keys and private queries from diagnostics.
* **Resume.** Missing tokens start fresh. Apply only complete pages. On lost replies retry prior tokens within budget, allowing drift. Preserve headers end to end. Dropped tokens look like first requests. Append only strictly advancing IDs. Otherwise preserve the list and offer restart. Changing data may hide header loss even with advancing IDs.
* **Restart.** Use one distinct error for expired, damaged or mismatched tokens. Replace the list on first complete page. Correct other input errors.
* **Rotate.** Deploy compatible readers and keys to all serving list APIs before switching issuance. Retain old readers through expiry plus skew. Apply key limits across issuers. Preserve compatibility or require explicit restart on rollback. Disable clients before removing routes.

## Consistency limits

Stable data, permissions and keys plus preserved tokens and once-applied complete pages yield ordered coverage. Counts and pages read independently. Earlier inserts can be missed. Moving rows can vanish or repeat. Exact exports need retained values or reproducible views with authorization and retention policy. IDs and counts cannot restore deletions.
