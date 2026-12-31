# ADR 006 — Safe-by-default signals and optional OTLP export

## Decision

Provide health probes, source-redacted structured logs and unsampled trace correlation without external servers. Bind metrics and correlation through OpenTelemetry API. HTTP and gRPC tracing needs no metrics SDK. Share metric views across export and tests.

* **Export.** OTLP export is opt-in per process and nonblocking. Fail fast on initialization errors. Drop batches during outages or slowdowns to protect requests, commits, operation deadlines, caller reserves and shutdown. Flush traces and metrics concurrently under one process deadline. Isolate one-shot migrators with structured stdout and redacted stderr.
* **Instrumentation.** Use a thin Go log correlation handler, official HTTP/gRPC instrumentation over verified OTLP/HTTP TLS and standard Go runtime metrics collected without global pauses with bounded buckets. Avoid custom transport instrumentation and competing scrapers. Components report runtime health, trust outages, commits, idempotency and job attempts. Long-lived processes log parallelism, GC target and soft-limit presence once at startup without secrets.
* **Cardinality.** Use standard views bounded by service, route template, RPC method, queue, kind and outcome codes. Before routing or without matches retain method, status and public code. Mark unmatched access logs. Exclude entity IDs, keys, raw paths, queries, client IPs, tokens and raw errors from labels, spans and access logs.
* **Events.** Choose safe fields at source. Structured values redact credentials, verified identities and account lookups. Login bindings refuse text and JSON serialization. Individual token and nonce fields remain sensitive. Names impose no masking, keeping token counts visible. Formatting, extraction and containers can leak secrets. Never log raw credentials, cookies, headers or payloads.
* **Checks.** Extend CI CodeQL credential models for product sources. Formatting, opaque arguments and unknown sources can evade injection checks. Test actual output independently.
* **Tracing.** Propagate only W3C `traceparent`. Strip external state and baggage. Link first delivery through request, commit, enqueue, relay, broker and inbox. Start new traces for retries, long job delays and inbox redrives. Link valid parents when available. Short delays can keep the original trace. Products link fan-in inputs.
* **Panics.** The nilshift trace provider omits automatic exception events so panic values stay out of exported spans. The panic still propagates to the caller. Products must redact attributes, events and errors they record explicitly. Hosts that supply their own provider control its panic recording policy.
* **Attempts.** Record cooperative shutdown, deferral and requested cancellation without setting span status. Mark independent failures including uncertain commits even during cancellation. Stop requests cannot establish external outcomes.

## Trade-offs and reversal triggers

Separate misconfiguration, missing privileges, outages, uncertain outcomes and incomplete shutdown. Preserve startup phase through cleanup errors. During service prioritize unfinished work over cleanup and transport failures. Count each command decision once. Separate holds, unresolved deliveries and expired results from technical failures. Bounded shutdown can drop signals. Resolve disputes against authoritative stores.

Standard conventions favor dashboard and library compatibility over custom naming. Backend ships portable OTLP/Prometheus/Grafana definitions. Operators own collectors, storage, routing and dashboards. Reconsider Prometheus, VictoriaLogs, Tempo, Grafana and Alertmanager for VictoriaMetrics, Loki, Jaeger or non-AGPL dashboards when measured cardinality, retention, object storage or licensing warrant it.

[Technology stack](../technology.md) · [Operations](../operations/README.md)
