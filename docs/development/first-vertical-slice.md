# First executable vertical slice

This local-only slice demonstrates a stateless HTTP publisher, independent
Pub/Sub push subscriptions, and item and audit projections in PostgreSQL.
It is not a product integration or a production deployment.

## Prerequisites

- Docker with Docker Compose.
- Python 3.12 or newer.
- Local credentials are not used; the publisher and bootstrap fail unless
  configured for the Compose Pub/Sub emulator.

## Start the local services

If `.env` does not already exist, copy `.env.example` and replace the three
consumer and administrator placeholder values with different local-only passwords. For an existing
`.env`, add `AUDIT_PROJECTION_DB_PASSWORD` if needed. The ignored `.env`
file is used by Compose; do not commit it.

```sh
if [ ! -e .env ]; then cp .env.example .env; fi
python3 -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
docker compose --profile demo -f compose.yaml -f compose.demo.yaml up --build -d pubsub postgres publisher item-projection-consumer ack-fault-proxy audit-consumer audit-ack-fault-proxy
docker compose --profile demo -f compose.yaml -f compose.demo.yaml run --rm pubsub-bootstrap
```

The bootstrap uses the Pub/Sub client library to create `demo-events` and
`demo-item-projection` and `demo-item-audit`. Each subscription pushes through
its own test-only proxy, which normally forwards to its consumer and can
inject a one-time lost response after commit. The publisher is available at
`http://127.0.0.1:8080`; the item and audit consumer test endpoints are at
`http://127.0.0.1:8081` and `http://127.0.0.1:8082`.

The base `compose.yaml` contains only the reusable Pub/Sub emulator.
Start it for independent service development with
`docker compose up -d pubsub`; this requires no Platform database
credentials. The emulator joins the stable Platform-owned Docker network
`robe-event-platform-dev`. Independently maintained local service Compose
projects can attach to that network and reach the emulator as `pubsub:8085`;
the host-mapped endpoint remains `127.0.0.1:8085`.

The existing publisher, Item and Audit consumers, their test proxies,
PostgreSQL, and demo bootstrap remain in `compose.demo.yaml` behind the
`demo` profile. Their implementation and integration tests remain in this
repository and are run by combining `compose.yaml` and `compose.demo.yaml`
with `--profile demo`.

The custom PostgreSQL initialization image copies the init script and SQL
into the image instead of bind-mounting them from the workspace. This avoids
permission failures when the container's PostgreSQL user cannot traverse a
private home directory. It initializes the consumer role, schema, and
initial tables only when its data volume is empty. The consumer role owns
only the `item_projection` schema; the publisher has no database credentials. The
password variables are applied during that first initialization, so keep
the PostgreSQL and consumer password values aligned with the stored role passwords when reusing the
named volume. Changing `.env` does not change existing database passwords.
If initialization fails after PostgreSQL creates the data directory, it will
not automatically rerun on restart; inspect and repair that volume rather
than assuming the schema was created.

The `audit-migrate` service runs before the audit consumer. It applies the
versioned audit schema in a transaction, including on an existing volume,
without modifying item-consumer data. Re-running it verifies the recorded
version and checksum and confirms the audit login. It does not rotate existing
passwords; an unexpected pre-existing audit schema or role causes an explicit
failure. To run it independently, use
`docker compose --profile demo -f compose.yaml -f compose.demo.yaml run --rm audit-migrate`.
The non-login schema owner is separate from the audit runtime role, which can
insert audit records and read only their IDs and content hashes, but cannot
modify or delete them. The audit projection retains the validated event
fields indefinitely for this demonstration, not arbitrary raw payloads.

## Verify

For lifecycle candidate preparation and metadata checks, install the pinned
shared Engineering CLI into the project virtual environment:

```sh
. .venv/bin/activate
python -m pip install -r .github/requirements-metadata.txt
```

In Fish, activate it with `source .venv/bin/activate.fish` instead. Use
`eng-lifecycle` from this activated environment so scoped commits
automatically generate the Python badge from the staged manifest. The
readiness and CI metadata checks are non-mutating; they fail on drift.
The badge JSON is committed before candidate review and approval. The
version is pinned in the requirements file and may be updated by repository
owners after reviewing a newer Engineering revision.

Unit tests:

```sh
. .venv/bin/activate
pytest tests/unit
```

End-to-end tests require the Compose services above. They use unique test
events and leave existing rows intact; new test rows remain in the demo
database. One scenario stops and restarts the Compose `postgres` service, so
do not run the suite while others depend on it. Tests use the loopback-mapped
demo database and do not target GCP.

For regression verification while the local development stack is in use, use
the `Pub/Sub and PostgreSQL integration` GitHub Actions check on a pull
request. It runs the Compose services and tests on an isolated runner, not
against the developer's running containers or local database.

```sh
set -a
. ./.env
set +a
pytest tests/e2e -q
```

The end-to-end suite verifies broker acceptance separately from persistence,
successful projection, duplicate handling, event-ID and business-key
conflicts, database recovery, and a commit-before-ack response loss. It also
checks independent fan-out and recovery in both directions, concurrent audit
delivery, audit rollback, and database role boundaries.

The migration test writes uniquely identified item records and leaves them in
the database. With PostgreSQL running and the environment exported as above,
`pytest tests/migration -q` verifies that the audit migration preserves those
records and can be repeated. It starts a migration container and requires the
administrator password. Run it only against an authorized local test database.

## Service developer workbench

The Workbench's primary view is an interactive service topology. It reads
service descriptors and Pub/Sub emulator configuration without consuming
messages. Start the Platform emulator and independently maintained
services first; for the Gmail example, follow the service repository's local
synthetic round-trip setup and leave its Compose project running.

From the Platform repository root, start the Workbench:

```sh
docker compose -f compose.yaml -f compose.workbench.yaml up --build -d workbench
```

This default leaves synthetic publication disabled; local message observation
is still available for topics containing only permitted synthetic data. To
use publication and observation together, explicitly enable publication for
the Workbench startup instead:

```sh
WORKBENCH_SYNTHETIC_PUBLISH_ENABLED=true docker compose -f compose.yaml -f compose.workbench.yaml up --build -d workbench
```

In Fish, use `env WORKBENCH_SYNTHETIC_PUBLISH_ENABLED=true docker compose -f
compose.yaml -f compose.workbench.yaml up --build -d workbench`. Supply the
override again when recreating the Workbench; otherwise Compose uses the safe
default of `false`. Recreating the Workbench clears in-memory observation
sessions, so stop and review them before changing the setting.

To enable the separate synthetic performance experiment, explicitly enable
both publication and benchmarking:

```sh
WORKBENCH_SYNTHETIC_PUBLISH_ENABLED=true WORKBENCH_SYNTHETIC_BENCHMARK_ENABLED=true docker compose -f compose.yaml -f compose.workbench.yaml up --build -d workbench
```

In Fish, prefix the Compose command with
`env WORKBENCH_SYNTHETIC_PUBLISH_ENABLED=true WORKBENCH_SYNTHETIC_BENCHMARK_ENABLED=true`.
Both features remain disabled by default. The benchmark view selects a
service-owned request template and supports 1–100 transactions, a target
publication rate up to 10 per second, publisher concurrency 1–4, and an
output-observation window of 1–60 seconds (default 10 seconds). Confirm that
the request and declared output topics contain only permitted synthetic,
non-sensitive data before starting. The Gmail scenario resolves each unique
synthetic source identity to the same fixed fixture; it does not use Gmail
authentication or access Gmail.

For optional service-span durations, start the local telemetry composition
and configure the Workbench OTLP endpoint to
`http://otel-collector:4318`. Without a collector or Jaeger, the experiment
still runs and reports span telemetry as unavailable.

Open `http://127.0.0.1:8083`. The Workbench joins the shared
`robe-event-platform-dev` network and reads the Gmail service at
`http://email-gmail:8000`, configured in `compose.workbench.yaml`. To add a
service, configure its HTTP origin in `WORKBENCH_SERVICE_URLS`; it must expose
the platform-owned descriptor contract at
`/.well-known/robe-service.json`. The Workbench does not scan the network or
require service-specific adapter code. Health, declared messaging, and
runtime-discovered resources are displayed as separate evidence.
The graph follows message flow from left to right, including fan-out and
dead-letter branches; infrastructure status is shown separately. Select a
node or infrastructure status to inspect its evidence and configuration.
Edge labels use `D` for declared and `O` for observed evidence.
On narrow screens, use the graph controls to zoom and pan for detail.
Where a declared consumption is already represented by a declared
topic-to-subscription-to-service path, its direct shortcut is omitted; select
the service or topic to inspect the declaration. Dead-letter declarations
are also shown in details rather than as service publications. An observed
subscription dead-letter policy is displayed as a configuration relationship
to its target topic, not proof that forwarding occurred.
The graph uses Dagre's directed layout and recalculates on refresh; feedback
cycles may require edges to travel against the primary direction.

Synthetic publication is disabled by default. To enable it in the local
Workbench composition, use the explicit startup override above. Select an
observed topic, choose a service-owned
template, inspect its generated envelope and edit its JSON payload, then
explicitly publish. The service must advertise the template and its
same-origin Draft 2020-12 JSON Schema in its descriptor. Schemas may use local
references but must not require remote retrieval. Each new message gets a
fresh service-generated identity. Broker acceptance is not proof of delivery
or processing; a timeout leaves acceptance unknown. Do not retry blindly.
Only synthetic, non-sensitive data belongs in these templates. Keep the
Workbench bound to loopback and use this development network only with
trusted local clients; it is not an authenticated production API.

### Local message observation

The **Message observation** view captures messages with separate, temporary
Workbench-owned pull subscriptions. Select discovered topics before starting
the session; for the Gmail example, select both
`projects/robe-local/topics/communication-email-retrieval-requests` and
`projects/robe-local/topics/communication-email-retrieved`. Confirm that
these topics contain only permitted synthetic, non-sensitive data, then
explicitly start observation. The Workbench creates its observer
subscriptions before the session becomes active. It never pulls from or
acknowledges the Gmail service's application subscription.

With observation active, use **Service topology** to select the retrieval
request topic, choose **Synthetic email retrieval request**, and explicitly
publish it. Return to **Message observation** to inspect the request and
resulting retrieved-email message. The captured envelope and payload are
available separately; the exact Pub/Sub message ID and event, correlation,
causation, and nested `*_id` values can be used to filter related captures.
Broker publish time, event `occurred_at`, and Workbench observation time are
displayed separately. They do not measure service execution or processing
duration.

Stop the session to delete its temporary observer subscriptions. Clear a
stopped session to remove its retained captures. Captures are held only in
Workbench memory, limited to 200 messages per session and 64 KiB of message
data per capture, and expire one hour after stopping. Larger message bodies
are omitted while their metadata remains visible. A Workbench restart clears
all captured session data. Shutdown attempts to delete observer subscriptions,
but an abrupt termination or broker error can leave them behind. The Workbench
requests a one-hour subscription expiration policy, but automatic expiration
in the emulator has not been verified and is not guaranteed. Inspect local
subscription inventory after an interrupted session; identify any
`workbench-observer-` resources before removing them, and never remove
application-owned subscriptions. The synthetic-data confirmation is a
developer attestation, not content validation: any publisher on an observed
topic can send data to the observer. The separate Performance experiment view
uses an identifier allowlist and metadata-only capture for its generated
transactions; the optional local tracing workflow below adds distributed
trace context and service execution spans without changing
application-processing ownership.

### Local synthetic performance experiments

The **Performance experiment** view requires both
`WORKBENCH_SYNTHETIC_PUBLISH_ENABLED=true` and
`WORKBENCH_SYNTHETIC_BENCHMARK_ENABLED=true` when starting the Workbench.
Choose the Gmail synthetic retrieval template, set the transaction count,
target publication rate, publisher concurrency, and output-observation
window, then confirm that both the request and declared output topics contain
only permitted synthetic, non-sensitive data. The server enforces limits of
100 transactions, 10 publications per second, concurrency 4, and a
60-second observation window. The window defaults to 10 seconds and begins
after outstanding publication calls settle. A benchmark-capable synthetic
template must declare its expected output topics and event types in
`benchmark_outputs`; each topic must be declared as published by the service.

The experiment creates a Workbench-owned observer before publishing and
retains only allowlisted transaction metadata. **Stop experiment** halts new
publication scheduling, drains in-flight publishers, and still observes for
the configured window before finalizing results. The experiment distinguishes
broker acceptance from correlated output observation and optional Jaeger
spans; missing telemetry, publisher timeouts, observation errors, and
evictions are reported separately. This bounded local experiment is not a
production load test and does not use Gmail authentication or the live Gmail
API.

### Optional local distributed tracing

The trace-only local stack is optional. It uses the Platform-owned
OpenTelemetry Collector and Jaeger on the existing development network; it
does not connect to GCP or require a paid service. The Collector is not an
application startup dependency. If it is unavailable, processing continues
and traces may be dropped.

Start the Pub/Sub emulator and then the optional Collector and Jaeger:

```sh
docker compose -f compose.yaml up -d pubsub
docker compose -f compose.telemetry.yaml up -d
```

In the Gmail service repository, start the synthetic service with OTLP
export enabled:

```sh
env OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 docker compose up --build -d
```

Start the Workbench with local tracing and both synthetic publication and
performance experiments explicitly enabled:

```sh
env OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 WORKBENCH_SYNTHETIC_PUBLISH_ENABLED=true WORKBENCH_SYNTHETIC_BENCHMARK_ENABLED=true docker compose -f compose.yaml -f compose.workbench.yaml up --build -d workbench
```

Open the Workbench at `http://127.0.0.1:8083` and Jaeger at
`http://127.0.0.1:16686`. In **Message observation**, select the Gmail
request and retrieved-event topics, confirm that both contain only permitted
synthetic, non-sensitive data, and start observation. In **Service topology**,
explicitly publish the Gmail synthetic retrieval request. The captured request
and retrieved event show a separate `trace_id`; use it to filter captures or
open the trace in Jaeger. The trace includes fixture retrieval, normalization,
and output-publication spans. Fixture retrieval is synthetic, and output
publication duration measures broker acceptance—not delivery or downstream
processing.

Trace context uses Pub/Sub attributes and does not alter event JSON or
`event_id`, `correlation_id`, `causation_id`, or Pub/Sub `message_id`.
Telemetry excludes email bodies, subjects, sender/address data, and
email/account/thread identifiers. Local sampling is always on. Omitting
`OTEL_EXPORTER_OTLP_ENDPOINT` disables export; it is safe to stop the
Collector while services continue running. Jaeger trace storage is
ephemeral.

In **Performance experiment**, start a bounded Gmail retrieval run and inspect
the available span-duration percentiles alongside publication and output
latencies. Jaeger is optional; the benchmark remains usable when trace
collection is unavailable.

The **Demonstration diagnostics** view retains the reference publisher,
Item/Audit consumer observations, and diagnostics described below. It is
separate from the normal topology view and loads only when selected.

## Optional demonstration diagnostics

Set `WORKBENCH_DB_PASSWORD` in `.env` to a separate local-only password.
With the demo PostgreSQL and consumers started as described above, run:

```sh
docker compose --profile demo -f compose.yaml -f compose.demo.yaml -f compose.workbench.yaml -f compose.workbench.demo.yaml up --build -d workbench-provision workbench
```

The `compose.workbench.demo.yaml` overlay provisions a dedicated reader role
on the existing database volume without changing consumer data. The
provisioning container needs the local administrator password; the API
receives only its reader password. The role has read grants on the two
consumer schemas, not write grants. As with other existing roles, changing
the environment password does not rotate the stored password; restore the
original or explicitly administer rotation. Existing unexpected or
privileged workbench roles cause provisioning to fail.

The reference diagnostics include HTTP liveness, a database connection check,
known-resource checks, emulator inventory, and independently observed
database records. A missing row does not establish failure, and an
unavailable source is unknown. A stored row does not prove publication,
delivery, or acknowledgment. Timestamps are database transaction-time values,
not commit timestamps; sorting and pagination are best effort and do not
establish global order or complete history. The item observation list uses
ledger rows; an item projection without a ledger entry is discoverable only by
inspecting its event UUID. Audit fields are stored projection values, not a
raw event archive. Partial list results do not offer a next-page cursor;
refresh after recovery. Demonstration diagnostics have no Docker or
fault-control interface; synthetic publication and performance controls live
in separate views.

After exporting `.env`, `pytest tests/workbench -q` verifies the workbench
against the running local stack. It publishes a uniquely identified demo
event and leaves the resulting rows in the local database. Use it only with
an authorized test stack. The workbench is intended only for trusted local
development, not deployment or production observability.

To verify that resource discovery updates without a Workbench restart, create
resources directly in the local emulator while the Workbench is running. These
commands change only the emulator; the Workbench inventory endpoint performs
read operations only. From the repository root, run:

```sh
PUBSUB_EMULATOR_HOST=127.0.0.1:8085 PUBSUB_PROJECT_ID=robe-local .venv/bin/python - <<'PY'
from google.cloud import pubsub_v1

project = "robe-local"
publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
topic = publisher.topic_path(project, "workbench-discovery-demo")
empty_topic = publisher.topic_path(project, "workbench-discovery-empty")
publisher.create_topic(request={"name": topic})
publisher.create_topic(request={"name": empty_topic})
for subscription_id in ("workbench-discovery-one", "workbench-discovery-two"):
    subscriber.create_subscription(request={
        "name": subscriber.subscription_path(project, subscription_id),
        "topic": topic,
    })
publisher.transport.close()
subscriber.transport.close()
PY
```

Select **Refresh** in the Workbench. Both topics and subscriptions should
appear, including both subscriptions' reported relationship to the first
topic and the second topic with no subscriptions. Then remove only those
resources from the emulator and refresh again:

```sh
PUBSUB_EMULATOR_HOST=127.0.0.1:8085 PUBSUB_PROJECT_ID=robe-local .venv/bin/python - <<'PY'
from google.cloud import pubsub_v1

project = "robe-local"
publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
for subscription_id in ("workbench-discovery-one", "workbench-discovery-two"):
    subscriber.delete_subscription(
        request={"subscription": subscriber.subscription_path(project, subscription_id)}
    )
for topic_id in ("workbench-discovery-demo", "workbench-discovery-empty"):
    publisher.delete_topic(request={"topic": publisher.topic_path(project, topic_id)})
publisher.transport.close()
subscriber.transport.close()
PY
```

If these example IDs already exist, substitute a unique suffix in both
commands. The emulator's topic and subscription inventory is independent of
the Workbench's read-only discovery API.

The Pub/Sub emulator supports local HTTP push but does not validate
production HTTPS push authentication or IAM. Its message retention is not
configurable and differs from production. The emulator and local PostgreSQL
do not establish Cloud SQL or production Pub/Sub reliability behavior.
Dead-letter resources and poison-message isolation are intentionally outside
this increment, as are cloud integration tests.
