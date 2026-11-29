# ADR-0007: Local Workbench-Owned Message Observation

- **Status:** Accepted
- **Date:** 2026-11-27
- **Accepted:** 2026-11-28

## Context

The Workbench currently discovers local topics and subscriptions and can
explicitly publish a service-owned synthetic message, but it cannot show
messages accepted by the emulator. Developers need to observe a synthetic
request and its resulting event without reading from or changing an
application-owned subscription.

The Gmail retrieval example provides a concrete path: a synthetic retrieval
request is published to `communication-email-retrieval-requests`, and the
service publishes a synthetic retrieved event to `communication-email-retrieved`.
Broker acceptance, message delivery, and service processing remain separate
facts. The request asks to implement message capture for this local workflow
while deferring structured service telemetry and performance benchmarking.

## Decision

Add a developer-controlled observation view to the local Workbench:

- Observation is available only when the configured Pub/Sub endpoint and
  project exactly match the local emulator. Developers choose from the
  Workbench's discovered topics and explicitly confirm that every selected
  topic contains only permitted synthetic, non-sensitive data.
- This confirmation is an attestation, not a content or publisher filter.
  The observer captures whatever is published to the selected topics,
  including messages from publishers other than the Workbench. Topic owners
  and developers must ensure all traffic is permitted and non-sensitive.
  The loopback-bound Workbench and its development network are for trusted
  local clients, not an authenticated or authorized production environment.
- Starting a session creates a uniquely named, Workbench-owned pull
  subscription for each selected topic before reporting the session as
  running. The Workbench never pulls from or acknowledges an
  application-owned subscription. It acknowledges only its own observer
  subscriptions after capture.
- A stopped session deletes only the observer subscriptions it created.
  Workbench shutdown also attempts cleanup. Each temporary subscription is
  requested with ten-minute message retention and a one-hour inactivity
  expiration policy. A failed deletion is reported and leaves the session
  requiring cleanup; clearing is allowed only after successful stopping.
  Abrupt termination bypasses shutdown cleanup and loses the in-memory
  ownership list. Automatic expiration in the emulator has not been
  verified, so it is not a guaranteed crash-recovery deadline. After an
  interruption, inspect the local inventory and identify
  `workbench-observer-` resources before removing them; do not remove
  application-owned subscriptions. A broker-side create that succeeds despite
  a client timeout may likewise leave a resource outside the known list.
- Captures retain the Pub/Sub message ID and broker publish timestamp,
  envelope identifiers and event occurrence timestamp when present, and the
  Workbench observation timestamp. Captured envelopes and payloads can be
  inspected and filtered by the actual message, event, correlation,
  causation, and nested `*_id` values. These timestamps do not establish
  service execution or processing duration.
- Capture is process-local and bounded: one active session, at most four
  retained sessions, eight topics per session, 200 messages per session, and
  64 KiB of message data per capture. Completed sessions expire after one
  hour; developers can stop or clear sessions explicitly. Oversized message
  bodies are omitted while their metadata remains inspectable. The one-hour
  capture retention period starts on stopping, not while a session is active.
  A Workbench restart clears captured session data.

Synthetic publication remains independently disabled by default and must be
explicitly enabled at Workbench startup. It is restricted to the same local
emulator and discovered topics, with browser intent checks and validation
against the selected service's declared schema. Schema validation checks
structure, not whether content is synthetic or non-sensitive. Enabling
publication does not start observation; observation does not enable
publication.

## Alternatives

Reading application-owned subscriptions would interfere with independent
consumer progress and is prohibited. A centralized durable event store would
add persistence, retention, access-control, and operational responsibilities
unnecessary for local synthetic experiments. Structured service telemetry
could provide authoritative processing outcomes, but its contract and
instrumentation are not part of this increment.

## Consequences

Developers can create observers before publishing a synthetic request and
inspect the resulting messages without changing application subscription
state. The Workbench creates temporary local broker resources and must clean
up only its own resources. Captures are intentionally volatile and permitted
only for synthetic data, subject to developer attestation. Observation is not
a service-processing trace or a performance measurement: even a difference
between correlated broker publish timestamps includes unknown intermediate
work and cannot establish service execution duration.

Structured service telemetry, processing visibility, performance
benchmarking, remote broker access, sensitive payload access, and durable
capture remain deferred. This proposal supersedes only the local message
capture deferral in ADR-0004 and ADR-0006 upon acceptance; their other
boundaries remain in force.
