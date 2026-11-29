# ADR-0009: Local Workbench Synthetic Performance Benchmarking

- **Status:** Accepted
- **Date:** 2026-11-28

## Context

The local Workbench can publish service-owned synthetic messages, observe
messages through temporary Workbench-owned subscriptions, and correlate the
Gmail retrieval request and output. Optional OpenTelemetry tracing exports
the synthetic workflow to the local Jaeger stack. Developers need bounded,
repeatable measurements across these existing capabilities without treating
broker acceptance, observed output, and service execution as equivalent.

The existing Gmail template generates unique request event and correlation
identifiers, but reuses its synthetic account, message, and thread identifiers.
The observer is bounded, retains captured messages in memory, and currently
captures all traffic on selected topics. These limits must be reflected in
benchmark setup and result interpretation.

## Decision

Add a developer-controlled performance experiment to the local Workbench.
It is restricted to the local Pub/Sub emulator, service-owned synthetic
templates, explicitly confirmed synthetic-only topics, and a loopback
Workbench. A separate benchmark feature flag is disabled by default.
Experiments have explicit start and stop controls and use the existing
synthetic publisher, observer, and optional OpenTelemetry/Jaeger
infrastructure. They do not create an application subscription, alter
application data, make message processing depend on the Workbench, or add a
parallel message-capture or telemetry framework.

An experiment selects a service-owned template and configures transaction
count, target publication rate, publisher concurrency, and output-observation
window. Initial bounds and defaults are:

- Transaction count: 1–100, default 10.
- Target publication rate: greater than 0 and at most 10 transactions per
  second, default 1 per second.
- Concurrent publisher calls: 1–4, default 1.
- Output-observation window: 1–60 seconds, default 10 seconds.

The Workbench validates all limits server-side. The observation window begins
after outstanding publication calls settle, whether the run finishes its
configured count or the developer stops it. Stopping prevents new
publications, drains in-flight calls within bounded publication timeouts,
continues observation for the configured window, and then stops and cleans up
the Workbench-owned observer session.

Before publication, the Workbench obtains and validates a fresh
service-generated request for each logical transaction against the
service-owned schema. Each transaction has unique event and correlation
identities. The service template is responsible for making payload-level
synthetic identities unique when repeated business identifiers could
interfere with deduplication. For the Gmail fixture workflow, each generated
source account, message, and thread identity is unique within the experiment;
the service resolves those identities to the same fixed synthetic content.
The output event remains causally linked to its request and uses the
correlation identity for matching.

The Workbench starts its existing observer on the declared request and output
topics before publishing. Each synthetic template declares its expected
benchmark output topic and event type in `benchmark_outputs`; each topic must
be declared as published by the service. The observer accepts an experiment-specific
allowlist of generated transaction identifiers. It acknowledges messages
only through its own temporary subscriptions, retains metadata only for
allowlisted experiment messages, and does not retain message payloads for
benchmark results. Unrelated topic messages are not retained for the
experiment. The observer remains subject to its existing topic, session,
message, and lifecycle limits; unidentifiable messages, evictions, errors, or incomplete capture make
affected outcomes unknown rather than proving service failure.

Results keep evidence categories separate:

- **Publication:** attempted, broker-accepted, confirmed failed, and
  acceptance-unknown transactions. A publisher timeout is unknown and is not
  retried automatically.
- **Output completion:** a transaction is observed complete when an output
  event of the expected type matches its correlation ID and request
  causation ID. Duplicates are counted separately. An accepted transaction
  without a matching output by the observation deadline is reported as
  incomplete/not observed, not as a service-processing failure.
- **Throughput:** requested and achieved publication rates, broker-accepted
  throughput, and observed completion throughput, each with its measurement
  window and denominator.
- **Latency:** publication-call-to-broker-acceptance and
  broker-acceptance-to-first-observed-output percentiles, with sample counts.
  Unknown, incomplete, or observation-limited transactions are not included
  as zero-duration samples.
- **Service spans:** available durations grouped by existing span name and
  reported separately from publication and output-observation latency.

When configured, the Workbench queries the existing local Jaeger trace API
for transaction trace IDs after the observation window. Jaeger is optional:
missing trace context, unavailable Jaeger, or a trace not found is reported
as missing or unknown telemetry and does not fail or invalidate publication.
The Workbench stores only bounded experiment state and derived results in
memory, aligned with the observer's bounded session retention; it does not
persist message bodies or traces.

This decision supersedes only the performance-benchmarking deferrals in
[ADR-0004](0004-local-event-platform-workbench.md),
[ADR-0006](0006-service-oriented-workbench.md),
[ADR-0007](0007-local-workbench-message-observation.md), and
[ADR-0008](0008-opentelemetry-distributed-tracing.md). All other boundaries
and deferrals in those decisions remain in force. In particular, live Gmail
access, OAuth, remote Workbench access, GCP benchmarking, sensitive data,
durable capture, and production load testing are excluded.

## Consequences

Developers can compare broker acceptance, observed completion, and available
instrumented service execution in one bounded local experiment. Results
remain useful when telemetry or observations are incomplete because each
measurement reports its evidence and sample population.

The initial limits are deliberately modest and do not establish production
capacity or guarantee emulator throughput. Repeated Gmail fixture content
remains deterministic, but its source identities vary to avoid conflating
logical transactions through deduplication. The observer still requires an
explicit synthetic-only topic confirmation; its allowlist limits what the
benchmark retains, not what the local broker may publish.

Acceptance evidence includes:

- Disabled-by-default benchmark controls reject nonlocal, unconfirmed,
  unobserved, invalid, or out-of-bound requests without publishing.
- Each generated Gmail transaction has unique request, correlation, account,
  message, and thread identities; the service resolves each to the fixed
  synthetic fixture and emits a uniquely correlated output.
- Observation starts before publication, uses only Workbench-owned
  subscriptions, filters to the experiment allowlist, retains metadata only,
  and cleans up its subscriptions on stop.
- Publication acceptance, observed output completion, incomplete or unknown
  transactions, rates, latency percentiles, and available span durations are
  separately reported with counts and measurement windows.
- Missing telemetry, unidentifiable captures, observer errors, evictions, and
  publication timeouts are reported explicitly and do not become
  success-shaped or zero-duration results.
- The experiment can be stopped during publication, drains in-flight calls,
  observes for the configured bounded window, and returns a final result.
- The local application flow continues when Jaeger is unavailable, and no
  live Gmail API or authentication is used.
