# Circuit breaker

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Check the selected dependency's breaker before taking a slot.** Protect unrelated work during detection. Refuse even with free capacity when history predicts costly persistent failures and alternatives exist. Partial recovery complicates prediction.

## Reference model and states

Draft replays are local. New drafts need Catalog quotes. Tracking uses Carrier. Carrier, breakers and shared outbound slots are hypothetical.

`Buyer → Auth/route → Draft: local lookup → hit (snapshot) | miss → Quote breaker → Shared outbound slots → Catalog`; `Track → Tracking breaker → Shared outbound slots → Carrier` (refusal → Orders picks outcome; dispatched outcome+duration → its breaker). An entrance breaker breaks replays and tracking; separate breakers still let slow quotes fill the shared pool before the first error.

| State | Behavior & boundary |
| --- | --- |
| **Closed** | Miss takes permit+slot → Catalog; draft+replay save together. Authorized matching retry returns snapshot; conflict fails locally (neither samples Catalog). |
| **Slow successes** | Partial stall skews early observations toward fast calls while slow calls hold slots; tracking expires waiting (never blame Carrier). |
| **Open** | Completed attempts pass sample floor & error ratio → fail new drafts fast (`unavailable`); replays work; opening never reclaims active slots. |
| **Half-open** | Post-pause timer admits bounded real trials; failed trial reopens (timer permits asking; only outcome proves repair). |
| **Partial repair** | Synchronized timers flood cold Catalog (`1` trial/replica); full readmission after a lucky trial causes a second collapse. |
| **Restored** | Stagger trials, ramp admission watching latency/occupancy/errors; relapse cuts admission; close on sustained representative load (warm-key probes prove nothing). |

Staged return is a choice here: [Fowler (2014)](https://martinfowler.com/bliki/CircuitBreaker.html) closes on one trial; [Polan (Shopify, 2020)](https://shopify.engineering/circuit-breaker-misconfigured) models trial worker cost and lucky-success closure (scattering cuts coincidence without a fleet cap).

## Why the first failure can arrive too late

By [Little's Law (1961)](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf) ([DOI](https://doi.org/10.1287/opre.9.3.383)), `100` quotes/s × `20 ms` = `2` slots. If **`5%` take `6 s` and succeed**, those `5` calls/s alone need **`30` slots** (`+ 1.9` for the other `95`), exhausting a `30`-slot pool with zero errors.

Timeouts bound waits, caps bound occupancy and breakers limit future calls. [Reserving slots for Carrier](bulkhead.md#how-much-capacity-can-be-lent) protects tracking before timeout if ingress, local capacity and network survive. [Yanacek (AWS Lambda, 2022)](https://builder.aws.com/content/3EuxuD6bWtQ6gEp9FaKQfd3Z2AM/using-dependency-isolation-to-contain-concurrency-overload) limits threads awaiting placement so idle environments remain reusable before failures register.

## Which calls should share history?

| Scope | Transfers when | Risk |
| --- | --- | --- |
| Incoming route | All requests need same peer. | Draft-entry breaker breaks replays; counting replays hides quote faults. |
| Remote operation | Capability fails across replicas. | May span distinct partitions or priorities. |
| Logical peer | Operations share fate (faster trip). | Cheap reads mask broken writes; broken writes disable healthy reads. |
| Destination host | Caller can identify & bypass bad host. | LBs hide hosts; sparser samples; rerouted load overloads survivors. |

Scope Orders by **peer and operation**. Losing `1/4` of equal replicas (`25%`) escapes cutoffs `>25%`. Cutoffs `<25%` sacrifice `75%` healthy traffic. Ejection adds `+33%` per survivor. Clients lack shard maps and copying impedes repartitioning ([Brooker (2022)](https://brooker.co.za/blog/2022/02/16/circuit-breakers.html)). [de Water (Shopify Payments, 2022)](https://shopify.engineering/building-resilient-payment-systems) splits local acquirers by stable merchant country without reporting gains.

**State ownership** ([Montesi & Weber, 2016, Figs. 2–4](https://arxiv.org/pdf/1609.05830#page=3)): local replicas disagree; shared gateways pool sparse samples but spread misclassification, couple recovery, and need state sync; servers see aggregate load post-transport. In [Meta FOQS (2021), "Enqueue"](https://engineering.fb.com/2021/02/22/production-engineering/foqs-scaling-a-distributed-priority-queue/), the shard-owning host halts enqueue on latency/errors while ACKs stay bound to their encoded shard.

## Evidence and stop policies

Separate demand, dispatched attempts, unfinished calls, trials, refusals, and business results (`product unavailable` = peer answered; fallbacks mask failures). Breakers bias their samples: falling errors can mean open circuits, and admitting `1/100` gives `100%` trial success at `1%` goodput.

| Interaction | Impact |
| --- | --- |
| Timeouts & cancel | Short waits flag healthy calls; long waits delay trips; peer keeps running. [Cartmell (Grab, 2019)](https://engineering.grab.com/context-deadlines-and-how-to-set-them) splits call timeout, inherited deadline, and sibling cancel. |
| Retries | Final outcomes hide attempts; per-attempt weights retries. [Scott (Grab, 2018)](https://engineering.grab.com/designing-resilient-systems-part-2): order matters—each retry needs fresh admission; local refusal ends retries. |
| Load shedding | Pre-dispatch refusal ≠ peer evidence; remote background shedding ≠ interactive outage. |
| Low volume | 1 miss skews small samples; high floors never trip; time windows forget rare faults, count windows keep stale ones. |
| Biased samples | Half hosts healthy: 2 independent uniform trials succeed `1/4`; 2 pinned to 1 random host succeed `1/2`. |

**Traffic-shape shift:** [Martel (Shopify, 2026)](https://shopify.engineering/rust) merged workers into one process, breaking fixed per-shard failure counts, and adopted a one-sided binomial test (shadow-evaluated pre-enforcement) with separate concurrency and per-shop caps (retries/pinning still violate independence).

Prefer explicit server backoff. Generic errors let bad input trip circuits (Nygard, [*Release It!*, 2nd ed. 2018, ch. 4](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=6) and [1st ed. 2007, ch. 5 §§5.5–5.6](https://media.pragprog.com/titles/mnee/mnee-patterns.pdf#page=11)).

* **Stop** on consecutive errors or ratios and pause through persistent faults ([Fowler](https://martinfowler.com/bliki/CircuitBreaker.html)). Alternating failures never reach `2` consecutive despite `50%` loss.
* **Throttle** by demand versus acceptances per criticality with continuous recovery ([Cuervo, SRE ch. 21](https://sre.google/sre-book/handling-overload/), [`retry-with-backoff.md`](retry-with-backoff.md)). Local refusals count as demand only. Sparse clients lack visibility.
* **Budget retries** to limit extra attempts ([Brooker, 2019](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/), [`retry-with-backoff.md`](retry-with-backoff.md)). First attempts can still exhaust capacity. Bound waits for silent peers.

## Production evidence

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Netflix API** ([Schmaus, 2011](https://netflixtechblog.com/making-the-netflix-api-more-resilient-a8ec62159c2d); [Christensen, 2012](https://netflixtechblog.com/fault-tolerance-in-a-high-volume-distributed-system-91ab4faae74a)) | Shared-cache bypass led DB to throttle reads; DB-read breaker tripped at **80% error rate** with **157/200 API instances** serving local query-cache fallbacks; weekly views steady. Dedicated per-dependency pools/queues/timeouts fed rolling rates; periodic trials + full readmission. | Dedicated pool exhaustion blames that peer (Orders' shared pool cannot); stale cache preserves views but breaks quotes. No trial timeline or causal proof. |
| **DoorDash** ([Meiklejohn et al., SoCC 2022, §§3.3, 7](https://christophermeiklejohn.com/publications/socc2022-preprint.pdf#page=13)) | Crawler sent malformed input; intermediary mapped input error → server error, tripping upstream service/method breaker (behind LB) for valid users. | Fine-grained placement still fails when error semantics are corrupted. |
| **AWS DynamoDB (2015)** (SSoT: [`retry-with-backoff.md`](retry-with-backoff.md); [Bronson et al., HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=4); [Huang et al., OSDI 2022](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=7); [`cache-aside.md`](cache-aside.md)) | Metadata retry storm blocked administrative capacity-addition calls until operators paused metadata requests. | Repair, liveness, diagnostics, and override reversal need independent capacity; idle probes never prove load capacity. |

## What would demonstrate isolation?

Authorize before replay. Check [request identity](request-idempotency.md) and freshness. Classify each attempt once. Exclude late pre-trip replies from trials. Resolve uncertain writes by identity independently of Catalog. Bound trial concurrency and duration. Use eligible traffic or safe probes within warm-up capacity. [Netflix CHAP (Basiri et al., 2017, "Concentration")](https://netflixtechblog.com/chap-chaos-automation-platform-53e6d528371f) needed isolated clusters because fleet-wide injection diluted failures below thresholds. Inspect individual controllers too.

| Intervention | Required evidence |
| --- | --- |
| Slow quotes (no errors), then stop Catalog | Tracking reaches Carrier; local work keeps capacity; once open, quotes stop and no draft uses unverified prices. |
| Replay authorized draft; vary identity/input | Matching request returns snapshot with `0` Catalog calls or second writes; unauthorized/conflicting fail. |
| Restore 1 replica, then full capacity under load | Aggregate trials fit spare capacity; failed trial reopens; healthy partitions work; fresh drafts recover. |

The [runtime defaults in nilshift](../../decisions/012-runtime.md) preserve local replay without route-wide breakers. Broad readiness can still cause eviction. For slow or unpredictable calls bound waits and isolate capacity. Budget retries and shed selectively at capacity-aware servers.
