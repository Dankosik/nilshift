# ADR 006 — Safe-by-default signals and optional OTLP export

## Decision

Emit health probes, source-redacted structured logs, and unsampled trace correlation by default with zero external observability servers required; make external OTLP export strictly opt-in and non-blocking.

Instrument independently of export. Use OpenTelemetry API for correlation and metric binding. HTTP and gRPC trace defaults need no metrics SDK. Share filtering and aggregation across export and tests. Processes own exporter shutdown. Telemetry leaves operation deadlines and caller reserves intact.

* **Observability never decides business outcomes:** Telemetry initialization failures on enabled configs fail fast at startup, but runtime collector outages or export slowdowns drop telemetry batches rather than blocking requests, commits, or shutdown.
* **HTTP routes.** Spans and metrics carry the matched route template only when available. Pre-routing refusals and unmatched requests retain their method, response status and any public error code. Access logs label the missing route as unmatched. Never substitute the requested URL.
* **Signals.** Correlate Go structured logs with traces through a thin handler. Use official OpenTelemetry HTTP and gRPC instrumentation over verified OTLP/HTTP TLS. Collect standard Go runtime metrics without global pauses and bound histogram buckets. Avoid custom transport instrumentation and competing scrape listeners. Owning bricks automatically report runtime health and targeted failures (auth trust outages, commits, idempotency and job attempts). Long-running processes emit one redacted structured startup log with parallelism, GC target and soft memory limit presence so operators can spot misconfiguration without collectors.
* **Events.** Emitters choose safe fields and bounded outcomes. Direct structured logging redacts credentials, verified identities and browser account lookups. Field and group names carry no policy, keeping token counts visible. String conversion, error formatting and ordinary containers can expose secrets. Never log raw credentials, cookies, headers or payloads.
* **Analysis.** CI models credential flows to logs with CodeQL. Log injection checks can miss formatting that preserves secrets, unknown sources and opaque arguments. Products model additional sources. Test emitted events independently of scanner availability.
* **Bounded cardinality.** Bound metric labels with OpenTelemetry metric views to standard semantic conventions and bounded templates (service, route pattern, RPC method, queue, kind, bounded error/outcome codes). Never put entity IDs, keys, raw URL paths or queries, client IPs, tokens, or raw error strings into metric labels, span attributes, or access logs.
* **Trace context and async links:** Propagate W3C `traceparent` only (strip untrusted baggage and external state). Link the first delivery attempt across request → commit → enqueue → relay → broker → inbox; start new root spans with span links for retries, delayed executions, fan-in, and operator redrives.
* **Attempt outcomes and failures:** Cooperative worker shutdown, deferral and requested cancellation leave the attempt span status unset. Keep the outcome visible in telemetry. An independent failure during cancellation still marks the span as failed, including an unknown commit outcome. A stop request alone cannot establish whether an external action took effect.
* **Explicit assembly and bounded shutdown:** Keep telemetry selection explicit per process, keep one-shot migration commands isolated from long-running server lifecycles (reserving stdout for structured reports and stderr for redacted diagnostics), and flush metrics and traces concurrently under one bounded shutdown deadline.

## Trade-offs and reversal triggers

Distinguish local configuration, missing privileges, unavailable dependencies, uncertain outcomes and incomplete shutdown. Preserve the startup phase when cleanup also fails. Once serving, report unfinished work ahead of cleanup and transport failures. Count one decision per command and expose holds, unresolved deliveries and expired results separately from technical failures. Operators need the authoritative record to resolve a dispute.

* Bounded shutdown can drop trailing telemetry; operators must always verify durable business outcomes from authoritative stores rather than metrics or logs alone.
* Adopting standard OpenTelemetry semantic conventions prioritizes out-of-the-box dashboard and library compatibility over bespoke metric naming.
* Infrastructure owners operate collectors, storage, alert routing, and dashboards; backend artifacts remain portable OTLP/Prometheus/Grafana definitions.
* Revisit reference backends (Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager) when measured series cardinality, retention, object-store requirements, or AGPL licensing constraints justify VictoriaMetrics, Loki, Jaeger, or non-AGPL dashboards.

[Technology stack](../technology.md) · [Operations](../operations/README.md)
