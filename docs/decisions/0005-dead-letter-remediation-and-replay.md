# ADR-0005: Dead-Letter Remediation and Replay

- **Status:** Proposed
- **Date:** 2026-11-21

## Context

[ADR-0002](0002-messaging-and-reliability.md) accepts at-least-once delivery,
independent subscriptions per logical consumer, bounded retries, and a
dead-letter topic for messages that remain unprocessable. It states that
dead-lettering is an operational isolation mechanism, not proof of business
processing, and that dead-lettered messages require visibility, diagnosis,
controlled remediation, and a replay path. It leaves dead-letter ownership,
forwarding configuration, monitoring, access, retention, remediation, and
replay procedures open, and notes that Pub/Sub dead-letter forwarding is
best effort.

[ADR-0003](0003-persistence-independence.md) makes each consumer own its
persistence mapping and states that Pub/Sub is not a permanent event store,
so past events and rebuildable projections must not be assumed. Recovery
guarantees depend on separate retention and replay decisions.
[ADR-0001](0001-platform-and-deployment-strategy.md) requires least-privilege
identity and controlled changes. [ADR-0004](0004-local-event-platform-workbench.md)
makes the local workbench read-only and states it cannot diagnose why an
event is absent.

### Current implementation evidence

The local Compose configuration starts the Pub/Sub emulator. Its bootstrap
code creates the topic and two push subscriptions with push endpoints, but
does not configure a dead-letter policy. The item and audit HTTP consumers
validate events, persist them through consumer-owned transactions, and return
HTTP 204 after processing completes; malformed requests return 400, event
identity or business conflicts return 409, and database errors return 503.
Neither consumer implements dead-letter remediation or replay.

The end-to-end tests exercise recovery after a database outage and duplicate
safe redelivery after a response is lost post-commit. Test-only proxies can
hold deliveries or lose one acknowledgment; these are failure-injection test
helpers, not dead-letter handling. The development guide explicitly excludes
dead-letter resources and poison-message isolation from the local slice.
The repository root has no infrastructure directory, and no cloud deployment
was inspected. Therefore the evidence supports that dead-letter processing is
not implemented in the local slice or its inspected configuration; it does
not establish what externally configured GCP resources, if any, exist.

This is distinct from approved design: ADR-0002 requires bounded retries and
a dead-letter topic as the intended direction, plus visibility, diagnosis,
controlled remediation, and replay for dead-lettered messages. It leaves
their operational procedures and settings open. The proposal below does not
claim those capabilities exist or change any accepted ADR.

Constraints from the accepted decisions:

- A replay for one consumer must not change, or be taken as evidence about,
  other consumers' outcomes.
- Redelivery must remain safe through the stable `event_id` and each
  consumer's idempotent processing. Replay must not bypass deduplication.
- Producers and other consumers must not need to coordinate releases or
  access one another's data.
- Product-specific contracts and business rules stay outside this repository.
- Payloads may be sensitive; payload contents are not logged by default.

Failures have different causes, and remediation depends on the cause: a
consumer defect, a transient dependency outage, an invalid or unsupported
event, a contract-version mismatch, a misconfiguration, or a producer defect.
Some are fixed by correcting the consumer and redelivering unchanged; others
may call for a decision not to process, or a corrected event from the
producer. Altering a payload and re-sending it under the same `event_id`
would blur the meaning of event identity and is a significant risk.

Alternatives considered:

1. **Defer an operational procedure.** Avoids deciding details before a
   production need is known, but leaves ADR-0002's accepted remediation and
   replay direction without operational guidance when a message cannot be
   processed.
2. **Automatic redrive.** Messages are replayed automatically after a delay
   or after a deployment. It reduces operator effort for transient faults,
   but can create retry loops, amplify load on a failing dependency, and
   reprocess permanently invalid events. It also removes the human judgment
   needed to decide whether replay is appropriate. Pub/Sub's dead-letter
   forwarding is itself best effort and does not classify failures.
3. **Discard without a recorded disposition.** Simple, but can silently
   abandon events and conflicts with ADR-0002's rejection of silent
   acknowledgment.
4. **Central platform-owned remediation and replay service.** Offers
   consistent tooling, but adds a shared dependency and may require privileged
   access to multiple consumers' payloads or data. Its ownership and
   boundaries would need review against ADR-0003 and product boundaries.
5. **Consumer-owned, human-controlled recovery using shared conventions.**
   Each consumer owner diagnoses and decides, while the platform proposes
   common minimum expectations. It preserves independence, with possible
   inconsistency in practice and more per-consumer operational work.
6. **Consumer-local reprocessing from archive or snapshot.** May suit
   projection rebuilds, but requires a separately designed historical source
   (ADR-0003) and is not assumed for dead-letter recovery.

## Decision

Proposed for review; nothing here is approved or implemented.

Adopt a cautious, human-controlled recovery direction, recorded as principles
rather than a procedure. The preferred direction is alternative 5, with the
option of alternative 4 left to a separate reviewed decision if a concrete
shared need emerges.

1. **Dead-lettering isolates; it does not resolve.** A dead-lettered message
   does not establish whether the forwarding subscription's consumer processed
   it: processing might have committed before an acknowledgment was lost.
   It is not evidence about any other subscription. Dead-letter handling is
   scoped per consumer subscription, not per event across consumers.
2. **Diagnose before acting.** An operator should identify, where available,
   the affected subscription and consumer, the `event_id`, event type, source,
   and contract version, and the likely failure cause. Check the consumer's
   own durable processing evidence when it exists. A commit followed by a lost
   acknowledgment is possible, so a dead-lettered message alone does not
   establish whether processing committed; if available evidence cannot
   answer that question, record the outcome as unknown. Use envelope metadata
   and delivery/processing telemetry in keeping with ADR-0002, and avoid
   exposing payloads by default. Necessary payload inspection should be a
   deliberate, authorized, auditable action.
3. **Remediate the cause, not the message.** Prefer fixing the consumer,
   dependency, configuration, or supported-version gap, then redelivering the
   original event unchanged. Do not alter an event while retaining its
   `event_id`. If an event itself is wrong, the correction is a decision for
   the producer's owner, and whether it takes the form of a new event is open.
4. **Replay is a deliberate human decision, scoped narrowly.** Each replay
   targets a specific consumer subscription and must not redeliver to other
   subscriptions as a side effect. It begins with a small, observable
   selection rather than a bulk operation, and is relied upon only because
   consumers are idempotent per ADR-0002. Replay is a mechanism for repeated
   delivery, not a means to bypass deduplication.
5. **No automatic redrive by default.** Any automation requires a separately
   reviewed decision with safeguards against retry loops and load
   amplification.
6. **Record outcomes.** Each remediation should leave a reviewable record of
   who decided what, which messages were affected, the cause category, the
   action taken (replayed, deliberately not processed, or escalated), and the
   observed result. The record's location and format are open.
7. **Do not claim recovery without confirmation.** Replay should be confirmed
   from that consumer's own processing evidence, consistent with ADR-0003's
   position that convergence is not guaranteed. A message that expired or
   was not forwarded (forwarding is best effort) may be unrecoverable through
   this path. The consumer owner must explicitly assess the affected
   projection; do not assume it is complete.
8. **Least privilege.** Access to view, remediate, and replay is separated
   and granted minimally, in line with ADR-0001. Local tools such as the
   read-only workbench are not production remediation tools, and this
   decision does not extend them.

### Open decisions

These remain unspecified and need separate review before implementation:

- Who owns dead-letter topics, subscriptions, remediation, and replay for
  each consumer, and how the platform and consumer owners share
  responsibility, including on-call or escalation.
- Who is authorized to view, alter, replay, or discard, whether approvals or
  a second reviewer are needed, and how identities and audit are handled.
- Maximum delivery attempts, backoff, alert thresholds, and the point at
  which dead-letter volume or age triggers action.
- Retention of dead-lettered messages, the remediation record, and any
  archive, including how retention interacts with replay windows and with
  sensitive payloads.
- The replay mechanism, tooling, and interface; batching, rate limiting,
  ordering considerations, and halt conditions.
- How to classify failures and handle permanently unprocessable events,
  including a decision not to process and any quarantine state.
- How to detect messages missed by best-effort dead-letter forwarding.
- Whether corrected events are issued by producers and their relationship to
  the original `event_id`.
- Controls for handling sensitive data during diagnosis and replay.
- Whether any shared tooling or service is justified, and any environment
  differences from the local emulator.
- Testing and validation expectations, including cloud integration tests.

## Consequences

Keeping recovery human-controlled and consumer-scoped preserves independent
subscriptions and avoids shared mutable state or coupling to product
contracts and consumer storage. It also avoids implying that replay is safe
without idempotent consumers, or that dead-lettering equals completion.

The cost is operational effort and the risk of inconsistent practice across
consumers, slower recovery than automation would give, and reliance on
operator judgment and on telemetry and access controls not yet designed.
Narrow replay may leave a long tail of messages to recover. Retention limits
may make some messages unrecoverable, which the owner must then accept or
address through a separate historical source.

This ADR does not provide a recovery capability. Implementation, Pub/Sub and
Terraform configuration, tooling, runbooks, and tests are future work subject
to explicit tasks and appropriate review; unresolved implementation details
need not all be settled before unrelated application development proceeds.
The architecture overview's open assumption about retry and dead-letter
procedures should be updated if this ADR is accepted; this proposal changes
no existing document.

Pub/Sub dead-letter, retention, and replay behavior is service-specific and
should be revalidated against current Google documentation when concrete
choices are made.
