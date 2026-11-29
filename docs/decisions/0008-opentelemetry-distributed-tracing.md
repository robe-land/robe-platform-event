# ADR-0008: OpenTelemetry Distributed Tracing

- **Status:** Accepted
- **Date:** 2026-11-28

## Context

The local developer Workbench can publish and observe synthetic Gmail
retrieval messages, but the broker timestamps and business identifiers do not
show service execution or processing durations. Developers need to correlate
observed request and output messages with the Gmail service's retrieval,
normalization, and publication work.

[ADR-0002](0002-messaging-and-reliability.md) establishes event, correlation,
and causation identifiers and calls for processing telemetry, while leaving
trace propagation and sensitive-data controls open. [ADR-0004](0004-local-event-platform-workbench.md)
and [ADR-0006](0006-service-oriented-workbench.md) defer downstream tracing.
[ADR-0007](0007-local-workbench-message-observation.md) permits bounded,
Workbench-owned observation of explicitly confirmed synthetic, non-sensitive
messages. Robe Land has approved OpenTelemetry as its telemetry foundation.

The Workbench and Gmail retrieval service are independently maintained and
deployed. Local telemetry must remain optional, add no paid service
dependency, and not make collection part of the application-processing
path. The current Gmail retrieval path uses synthetic fixtures; it does not
access Gmail.

## Decision

Use OpenTelemetry APIs and SDKs in the participating applications, exporting
traces over OTLP to an optional, shared local OpenTelemetry Collector. The
Collector uses bounded memory and batching and exports to a local Jaeger
all-in-one instance. The Platform owns the Compose definition and Collector
configuration; Jaeger storage is ephemeral, and its UI is bound to
`127.0.0.1:16686`. Collector listeners are available only on the trusted
local development network. Pin the Collector and Jaeger container image
versions.

The local telemetry stack is started separately from application services.
Neither service depends on Collector or Jaeger startup or health. Applications
configure tracing only when an OTLP endpoint is explicitly supplied through
environment configuration. Use the OpenTelemetry batch span processor with
a bounded queue and export timeout; do not synchronously flush or export on
the application request path. Exporter configuration or collection failures
are reported diagnostically and must not affect service startup, health,
message validation, Pub/Sub acknowledgment, normalization, or output
publication. Spans can be dropped when collection is unavailable.

Use W3C Trace Context in Pub/Sub message attributes: `traceparent` and
optional valid `tracestate`. Do not propagate baggage. The Workbench's
explicit synthetic publisher injects the active producer context into the
request message. The Gmail push handler extracts context from the Pub/Sub
wrapper's message attributes and creates a consumer processing span. The
service propagates the active output-publisher context in the retrieved
message's attributes. Missing or malformed context is ignored and does not
reject an otherwise valid message; a consumer may start a new trace when
tracing is enabled. Message schemas and event JSON do not change.

Trace identity remains separate from business and broker identities:

- `trace_id` identifies a distributed trace; span IDs identify its operations.
- `event_id` identifies one logical event and remains stable across retries.
- `correlation_id` relates events within a workflow.
- `causation_id` identifies the direct cause of an event.
- Pub/Sub `message_id` identifies a broker message.

Instrument only the synthetic Workbench-to-Gmail path in this increment.
Create spans for Workbench publication, Gmail request processing, synthetic
fixture retrieval, normalization, and output publication. The retrieval span
must identify that it measures a synthetic fixture lookup, not a live Gmail
API call. The output publication duration ends when Pub/Sub accepts the
message; it does not measure delivery or downstream processing. Local
sampling is always on to make the workflow inspectable.

The Workbench observer extracts a valid trace ID from `traceparent` into a
separate `trace_id` field. Developers can filter/copy that ID and open its
Jaeger trace from message inspection. Trace context is correlation metadata,
not trusted identity or authorization; seeing a trace ID on a captured
message does not prove that the service processed it.

Do not export email bodies, subjects, sender/address data, headers, raw HTTP
bodies, or email/account/thread identifiers. Avoid automatic HTTP
request/response body or header capture. Span attributes are limited to
operational context such as service, stage, messaging system/destination, and
event type. The Workbench's existing synthetic-only message inspection
remains separate from telemetry.

The OTLP-based application instrumentation accommodates future GCP
compatibility. A later GCP deployment may configure an appropriately
authorized Collector pipeline for Cloud Trace; this ADR does not provision
GCP resources, establish cloud identity, or choose a production Collector
topology.

## Consequences

Developers can correlate the observed synthetic request and retrieved event
with actual service spans and inspect fixture retrieval, normalization, and
broker publication durations. Service owners retain their instrumentation
and do not import a shared runtime package or depend on the Platform
repository. The optional Collector provides a common local OTLP endpoint and
keeps Jaeger-specific export configuration out of the applications.

Local trace storage is volatile, and collector or exporter failure can lose
traces without losing application messages. Trace IDs are not proof of
processing. Context propagation adds metadata to Pub/Sub attributes but
leaves event identity and contracts unchanged. Only the local synthetic
workflow is sampled and instrumented; production sampling, retention,
authorization, and operational policies remain open.

This decision supersedes only the tracing/structured-service-telemetry
deferrals in ADR-0002, ADR-0004, ADR-0006, and ADR-0007, and only for this
local synthetic increment. It does not change their other boundaries or
approve remote Workbench access, sensitive message observation, GCP
deployment, centralized logging, aggregate metrics, load generation,
performance benchmarking, live Gmail/OAuth, or durable trace storage.

Acceptance evidence includes:

- A Workbench-published synthetic request and retrieved output carry one
  trace identity and are visible in Jaeger with distinct retrieval,
  normalization, and output-publish spans.
- Event, correlation, causation, and Pub/Sub message identifiers and event
  schemas remain unchanged.
- Missing/malformed context does not reject a valid message.
- Application processing and output publication continue when the Collector
  is unavailable.
- Exported spans contain no representative email content or business email
  identifiers.
