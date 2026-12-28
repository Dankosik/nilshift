# Graceful shutdown

Architectural study · 16 December 2026 · [Pattern catalog](../README.md) · [Runtime defaults](../../decisions/012-runtime.md) · [Operations](../../operations/README.md)

**How can a retiring replica hand off unfinished work safely?** Close admission, finish within budget and transfer remaining obligations to a recoverable owner. Keep old attempts safe after takeover. As stock replica B replaces A, waiting for idle can stall under load. Killing A cannot recall writes. Lost replies or acknowledgements risk duplicate or missing reservations. Citations describe separate systems.

## Who accepts, finishes and reclaims work

| Owner | Controls | Unproven alone |
| --- | --- | --- |
| Deployment controller | Replicas, retire start, force-exit | Router convergence, commit |
| Routing control plane | Membership, readiness | Caller-cached route |
| Forwarders & clients | Cached routes, conns, streams | Whether unanswered call acted |
| Queue | Durable jobs, claims, acks | Whether expired worker writes |
| Replicas A & B | Admission, tasks, prefetched jobs, deps | Shared-state exclusivity |
| Stock ledger | Stock, op outcomes, owner gen | Caller receipt, settlement |

Track request **R**, leased job **J** and committed job **K**. Settlement means durable acknowledgement. Release or expiry triggers redelivery.

1. Track R and J through last use, including prefetch and multi-operation connections.
2. Verify B ready. Withdraw routes and signal A independently. Stop polling and scheduling. Release unstarted jobs. Expiry covers lost releases.
3. Serialize registration and closure across new and open connections. Never report false emptiness. Refuse or bound stragglers.
4. Finish replies, renewals, commits and settlement. Count children under parents until completion or transfer, even if active counts rise.
5. Keep storage for checkpoints, queues for renewals and accepted sockets for replies after listener close until last use. Stop telemetry producers before bounded flush. Cancellation alone cannot prove exit.

Forced exit must tolerate missing notices, uncertain commits and lost telemetry.

## How much time is enough?

Caller timeout, queue lease, route lag, and grace run independently; longer grace can *increase* A/B overlap. Budget (`1 s` notice, immediate job stop, `3 s` request stragglers, `≤6 s` request work+reply post-admit, `≤8 s` job finish/checkpoint post-notice, `2 s` cleanup): Requests `1+3+6=10 s` (immediate cutoff → `11 s` exit, refusing stragglers); Jobs `1+8=9 s`; Exit `10+2=12 s`—holds only **under concurrent load** (ledger contention, callbacks, cancel). Local cutoffs bound route lag, never unbounded work; transport handoff ≠ caller receipt.

* **Routing & HTTP/2:** Outer routers can hit nodes whose inner proxy dropped endpoints; [KEP-1669 terminating endpoints](https://github.com/kubernetes/enhancements/blob/master/keps/sig-network/1669-proxy-terminating-endpoints/README.md#motivation) retains a local path during termination. HTTP/2 [RFC 9113 §6.8 (`GOAWAY`)](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8) signals shutdown, waits ≥1 RTT for racing streams, narrows last processed stream ID: higher streams move safely, unanswered streams at/below may have acted (no router convergence bound).

## Dual-writer overlap and crash survival

**Trace** (J reserves 1/10 units; `12 s` grace, `5 s` lease left, no shared tx): `0 s` A closes admission with J running → `3 s` A sends write (delayed; ledger still 10) → `5 s` lease expires, B claims J → `6 s` B reserves 1, acks J (**9** left; queue may forget J) → `8 s` delayed write hits ledger (unconditional → **8**; idempotent ledger → **9**). Killing A at `4 s`, or A committing pre-ack, splits: (1) **Idempotency**—stable business ID J (not delivery ID) bound to caller+intent, atomic commit+outcome at ledger, retained across replay window ([request idempotency](request-idempotency.md): Helland, RIFL, Featonby, Saltzer/Reed/Clark E2E); (2) **Fencing distinct commands**—monotonic owner generations checked atomically at ledger, [installed before B relies on exclusivity](distributed-lock.md#can-two-correctly-fenced-writes-lose-a-change) ([distributed lock](distributed-lock.md): Kleppmann fencing, Gray & Cheriton leases, Chubby).

| Interruption | Advance notice | Abrupt-loss recovery |
| --- | --- | --- |
| Pre-exec / rolled back | Release job or decline R. | Queue reassigns J; caller retries R unless accepted. |
| Write sent, unknown | Check J at ledger. | B submits to atomic decision; empty lookup misses in-flight write. |
| Committed, reply/ack lost | Send saved reply or settle J. | Caller gets saved R; redelivered J settles without double-reserve. |
| Long job interrupted | Checkpoint at step boundary. | Successor resumes (ahead skips; behind repeats). |

Keep obligations durable until settled/transferred; bind renewals/releases to delivery attempt; commit checkpoints with effects or make steps replay-safe; external effects (carrier booking) need external keys or reconciliation; renew only while progressing and assign exhausted-record owners.

**Drain vs. crash-only:** [Kramer & Magee (1990 §§II–III props. 1–3)](https://spiral.imperial.ac.uk/server/api/core/bitstreams/bfc13db8-4d0e-46aa-9ffc-d42e66a8506f/content#page=3) separate *passive* vs. *quiescent* (bounded quiescence needs cooperating initiators & independent tx—excludes downstream waits). [Candea & Fox (*Crash-Only*, HotOS 2003 §§1–5)](https://www.usenix.org/legacy/events/hotos03/tech/full_papers/candea/candea_html/) drop clean stops to test recovery every restart (fast recovery, durable state, short idempotent work; still allows traffic holdback). [Sridharan (2019)](https://copyconstruct.medium.com/testing-in-production-the-hard-parts-3f06cefaf592) stages control-plane drains; [Forero Cuervo (SRE 2016 ch. 20)](https://sre.google/sre-book/load-balancing-datacenter/#robust_approach_lame_duck) serves racing calls. Cheap reads / durable deterministic jobs with headroom use retry/redelivery; drain when interruption wastes heavy work, breaks sessions, or triggers retry surges—keeping one recovery path for unfinished work.

## Production evidence

| System & source | Observed mechanism / metric | Boundary / limit |
| --- | --- | --- |
| **Google lame duck & Borg** ([SRE ch. 20](https://sre.google/sre-book/load-balancing-datacenter/#robust_approach_lame_duck), [ch. 19](https://sre.google/sre-book/load-balancing-frontend/), [Borg 2015 §2.3](https://storage.googleapis.com/gweb-research2023-media/pubtools/pdf/43438.pdf#page=3)) | Active clients notified directly, idle via probes (1–2 RTT); **10–150 s** guidance serving racing calls; Borg preemption notice **~80%**. | Ch. 19: cached routes lag; 10–150 s service-dependent; Borg 80% = preemption, not rollout/convergence. |
| **GitHub vs. Slack** ([multibinder 2016](https://github.blog/news-insights/the-library/glb-part-2-haproxy-zero-downtime-zero-delay-reloads-with-multibinder/#haproxy-almost-safe-reloads); [Envoy 2021](https://slack.engineering/migrating-millions-of-concurrent-websockets-to-envoy/)) | Shared socket queue fixed microsecond HAProxy accept drops. Slack kept old Envoys **hours** draining WebSockets; reloads left divergent route snapshots. | Shared listener fixes accept drops only, not long session drains or route drift. |
| **AWS ALB/EKS** ([Biran et al. 2023](https://aws.amazon.com/blogs/containers/how-to-rapidly-scale-your-application-with-alb-on-eks-without-losing-traffic/)) | Scale-down sim peaking **623 replicas**: health tweak + **120 s** wait cut avg 504s **340 → 0**, leaving **30** node-probe 502s. | Multiple changes moved together; 120 s ≠ propagation bound or portable grace. |
| **FOQS** ([Facebook 2021](https://engineering.fb.com/2021/02/22/production-engineering/foqs-scaling-a-distributed-priority-queue/)) | Acks buffer pre-delete; lost update redelivers on expiry (at-least-once) or expires (at-most-once). | Sending ack ≠ durable settlement. |
| **Shopify** ([Puschke 2021](https://shopify.engineering/high-availability-background-jobs)) | **~40 deploys/day** starved restarted long jobs → per-iteration checkpoint + requeue. | Checkpoint vs. external-effect atomicity open. |
| **Confluent** ([Karantasis 2019 figs. 2–6](https://www.confluent.io/blog/incremental-cooperative-rebalancing-in-kafka/)) | Cooperative rebalance pauses only departing tasks; 3-worker bench (90 connectors/900 tasks): **14 min** start / **12 min** stop eager vs. **<1 min** cooperative. | Aggregate benchmark; single-worker latency includes rejoin wait. |
| **MapReduce** ([OSDI 2004 §§3.3,5.1,5.5](https://www.usenix.org/legacy/event/osdi04/tech/full_papers/dean/dean_html/#SECTION00055000000000000000)) | Killed **200 / 1,746** sort workers; re-ran local outputs; **933 s** (**+5%**). | Idle cluster + atomic publish; not saturated external-effect services. |

## Fleet exhaustion during rollouts

10 warm replicas × 100 jobs/s vs. 850 jobs/s (uniform, no retries; see [retry with backoff](retry-with-backoff.md) & [SRE ch. 22 updates](https://sre.google/sre-book/addressing-cascading-failures/#process-updates)): **Withdraw-first**—9 warm keep `+50/s`, 8 lack `50/s` (1 min adds **3,000** backlog → **≥20 s** at `150/s` spare once 10 warm). **Start-first**—20 ledger conns/replica vs. 220 cap: 10 old + 2 warming need **240** (2nd newcomer starved; premature readiness cuts capacity). Count **warm serving capacity** AND **all live processes** (incl. draining): **Slack (22 Feb 2022)** sequential discovery-agent restarts swapped warm caches for cold/flushed ones at peak → all-shard queries & retries ([retry with backoff](retry-with-backoff.md)); **AWS Kinesis (25 Nov 2020, [AWS](https://aws.amazon.com/message/11201/))** hit per-server thread caps where state rebuilds competed with serving → a few hundred servers/hr (**10:07 a.m. → 10:23 p.m. PST**); **Facebook Maelstrom ([OSDI 2018 §5.2.1 figs. 8–9](https://www.usenix.org/system/files/osdi18-veeraraghavan.pdf#page=12))** redirected messaging sessions at **min 42**, **~25 min** to halve, paced forced reconnects at **min 75**, and saw **>10×** post-partition replication saturating links.

### Deciding whether to retire another replica

[Liguori (Amazon)](https://aws.amazon.com/builders-library/automating-safe-hands-off-deployments/) batches up to **33%** retaining **≥66%** serving (premised on AZ headroom—yet 20% queues above). Track completions, errors, oldest job age, and shared dep pressure across versions & fleet ([SRE Workbook 2018 ch. 11](https://sre.google/workbook/managing-load/#handling-unhealthy-machines): warming nodes hide shortages; [ch. 16](https://sre.google/workbook/canarying-releases/#selecting-and-evaluating-metrics): attribution). Pause on degradation, shed avoidable load, confirm backlog age falls before resuming.

## How to challenge the handoff

Key checks:

| Intervention | Decisive observation |
| --- | --- |
| Race registration vs. closure (open conns + prefetched jobs). | Every op joins drain or stays unstarted/recoverable; no released dep touched. |
| Delay A’s write until B finishes; repeat reversed with lost ack. | Both leave **9** units, one recoverable reservation, settled job; distinct reservations succeed. |
| Delay *different* A command until B installs newer gen. | Ledger rejects A despite fresh ID; B updates normally. |
| Retire unannounced; repeat with slow successor & blocked telemetry. | Recovery finds last commit; diagnostics wait bounded; controller counts only serving capacity. |

No source measures the full request, queue and ledger chain. Measure late arrivals, last dependency use, unacknowledged commit recovery and replay headroom locally. Clean exit proves none.
