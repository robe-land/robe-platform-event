from __future__ import annotations

import json
from concurrent.futures import Future
from copy import deepcopy
from urllib.error import URLError
from uuid import uuid4

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from robe_event_platform.workbench import api, synthetic, topology

ORIGIN = "http://service:8000"
TOPIC = "projects/robe-local/topics/requests"
SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["event_id", "correlation_id", "payload"],
    "properties": {
        "event_id": {"type": "string", "format": "uuid"},
        "correlation_id": {"type": "string", "minLength": 1},
        "payload": {
            "type": "object",
            "required": ["value"],
            "properties": {"value": {"type": "string", "minLength": 1}},
            "additionalProperties": False,
        },
    },
    "additionalProperties": False,
}
MESSAGE = {
    "event_id": "f83d2df4-5b13-467c-8a38-a7d4a870f587",
    "correlation_id": "correlation-1",
    "payload": {"value": "synthetic"},
}
DESCRIPTOR = {
    "schema_version": 1,
    "service": {"id": "sample", "name": "Sample", "description": "Sample service"},
    "health": {"path": "/healthz"},
    "messaging": {
        "provider": "google-cloud-pubsub",
        "project_id": "robe-local",
        "topics": [
            {"id": "requests", "name": "Requests", "role": "consumes"},
            {"id": "results", "name": "Results", "role": "publishes"},
        ],
        "subscriptions": [],
        "synthetic_templates": [{
            "id": "request", "name": "Request", "topic_id": "requests",
            "template_path": "/template", "contract_path": "/contract",
            "benchmark_outputs": [{"topic_id": "results", "event_type": "sample.completed"}],
        }],
    },
}


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setenv("WORKBENCH_SYNTHETIC_PUBLISH_ENABLED", "true")
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "pubsub:8085")
    monkeypatch.setenv("PUBSUB_PROJECT_ID", "robe-local")
    monkeypatch.setattr(topology, "_service_urls", lambda: [ORIGIN])
    monkeypatch.setattr(api, "_discover_topics", lambda _: {
        "status": "available", "resources": [
            {"name": TOPIC}, {"name": "projects/robe-local/topics/results"},
        ],
    })
    documents = {
        f"{ORIGIN}{topology.DESCRIPTOR_PATH}": DESCRIPTOR,
        f"{ORIGIN}/template": MESSAGE,
        f"{ORIGIN}/contract": SCHEMA,
    }
    monkeypatch.setattr(topology, "_read_json", lambda url: deepcopy(documents[url]))
    return TestClient(api.app, base_url="http://127.0.0.1:8083")


def request_body(message=None):
    return {
        "origin": ORIGIN, "template_id": "request", "topic": TOPIC,
        "message": deepcopy(MESSAGE if message is None else message),
    }


def post(client, body, **kwargs):
    return client.post(
        "/api/v1/synthetic/publish", json=body,
        headers={"X-Workbench-Intent": "synthetic-publication", **kwargs},
    )


def test_template_discovery_and_preview_do_not_publish(configured, monkeypatch):
    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", lambda: pytest.fail("unexpected publication"))
    listing = configured.get("/api/v1/synthetic/templates", params={"topic": TOPIC})
    preview = configured.get("/api/v1/synthetic/template", params={
        "topic": TOPIC, "origin": ORIGIN, "template_id": "request",
    })
    assert listing.json()["templates"] == [{
        "id": "request", "name": "Request", "origin": ORIGIN, "service": "Sample",
        "output_topics": ["projects/robe-local/topics/results"],
    }]
    assert preview.json() == MESSAGE


def test_prepare_benchmark_requires_fresh_contract_valid_messages(configured, monkeypatch):
    original = topology._read_json

    def fresh_documents(url):
        if url == f"{ORIGIN}/template":
            message = deepcopy(MESSAGE)
            message["event_id"] = str(uuid4())
            message["correlation_id"] = message["event_id"]
            return message
        return original(url)

    monkeypatch.setattr(topology, "_read_json", fresh_documents)
    prepared = synthetic.prepare_benchmark(
        ORIGIN, "request", TOPIC, 3,
        {"status": "available", "resources": [
            {"name": TOPIC}, {"name": "projects/robe-local/topics/results"},
        ]},
    )
    assert len(prepared["messages"]) == 3
    assert len({message["event_id"] for message in prepared["messages"]}) == 3
    assert len({message["correlation_id"] for message in prepared["messages"]}) == 3
    assert prepared["output_topics"] == ["projects/robe-local/topics/results"]
    assert prepared["output_event_types"] == {
        "projects/robe-local/topics/results": ["sample.completed"],
    }


@pytest.mark.parametrize("outputs", [None, [], [{"topic_id": "requests", "event_type": "sample.completed"}],
                                      [{"topic_id": "results", "event_type": ""}]])
def test_prepare_benchmark_requires_declared_published_output_types(configured, monkeypatch, outputs):
    descriptor = deepcopy(DESCRIPTOR)
    descriptor["messaging"]["synthetic_templates"][0]["benchmark_outputs"] = outputs
    monkeypatch.setattr(synthetic, "_descriptor", lambda _: descriptor)

    with pytest.raises(HTTPException) as error:
        synthetic.prepare_benchmark(
            ORIGIN, "request", TOPIC, 1,
            {"status": "available", "resources": [
                {"name": TOPIC}, {"name": "projects/robe-local/topics/results"},
            ]},
        )
    assert error.value.status_code == 422


def test_prepare_benchmark_rejects_repeated_template_identity(configured):
    with pytest.raises(HTTPException) as error:
        synthetic.prepare_benchmark(
            ORIGIN, "request", TOPIC, 2,
            {"status": "available", "resources": [
                {"name": TOPIC}, {"name": "projects/robe-local/topics/results"},
            ]},
        )
    assert getattr(error.value, "status_code", None) == 502


def test_publish_validates_and_preserves_identity(configured, monkeypatch):
    calls = []

    class Publisher:
        transport = None

        def __init__(self):
            self.transport = self

        def publish(self, topic, data, **kwargs):
            calls.append((topic, json.loads(data), kwargs))
            result = Future()
            result.set_result("broker-message-1")
            return result

        def close(self):
            pass

    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", Publisher)
    edited = deepcopy(MESSAGE)
    edited["payload"]["value"] = "edited"
    response = post(configured, request_body(edited))
    assert response.status_code == 200
    assert calls == [(TOPIC, edited, {"retry": None, "timeout": 5})]
    assert response.json() == {
        "status": "broker_accepted", "topic": TOPIC, "message_id": "broker-message-1",
        "event_id": edited["event_id"], "correlation_id": "correlation-1", "causation_id": None,
    }


def test_publish_injects_w3c_context_without_changing_event_data(configured, monkeypatch):
    calls = []

    class Publisher:
        transport = None

        def __init__(self):
            self.transport = self

        def publish(self, topic, data, **kwargs):
            calls.append((topic, json.loads(data), kwargs))
            result = Future()
            result.set_result("broker-message-2")
            return result

        def close(self):
            pass

    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(synthetic.telemetry, "get_tracer", provider.get_tracer)
    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", Publisher)

    response = post(configured, request_body())

    assert response.status_code == 200
    topic, published, attributes = calls[0]
    assert topic == TOPIC
    assert published == MESSAGE
    assert attributes["traceparent"].startswith("00-")
    assert attributes["retry"] is None
    assert attributes["timeout"] == 5
    publish_span = next(span for span in exporter.get_finished_spans() if span.name == "messaging.publish")
    assert attributes["traceparent"].split("-")[1] == f"{publish_span.context.trace_id:032x}"
    assert published["event_id"] == MESSAGE["event_id"]
    provider.shutdown()


def test_rejects_invalid_payload_format_and_external_contract_reference(configured, monkeypatch):
    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", lambda: pytest.fail("unexpected publication"))
    invalid = deepcopy(MESSAGE)
    invalid["event_id"] = "not-a-uuid"
    assert post(configured, request_body(invalid)).status_code == 422
    invalid = deepcopy(MESSAGE)
    invalid["payload"]["value"] = ""
    assert post(configured, request_body(invalid)).status_code == 422
    remote = {**SCHEMA, "$ref": "https://example.test/untrusted"}
    original = topology._read_json
    monkeypatch.setattr(topology, "_read_json", lambda url: remote if url.endswith("/contract") else original(url))
    assert post(configured, request_body()).status_code == 502


def test_local_schema_reference_and_invalid_service_template(configured, monkeypatch):
    local = {**deepcopy(SCHEMA), "$defs": {"value": {"type": "string", "minLength": 1}}}
    local["properties"]["payload"]["properties"]["value"] = {"$ref": "#/$defs/value"}
    original = topology._read_json
    monkeypatch.setattr(topology, "_read_json", lambda url: local if url.endswith("/contract") else original(url))
    preview = configured.get("/api/v1/synthetic/template", params={
        "topic": TOPIC, "origin": ORIGIN, "template_id": "request",
    })
    assert preview.status_code == 200
    invalid = deepcopy(MESSAGE)
    invalid["payload"]["value"] = ""
    monkeypatch.setattr(topology, "_read_json", lambda url: invalid if url.endswith("/template") else (
        local if url.endswith("/contract") else original(url)
    ))
    assert configured.get("/api/v1/synthetic/template", params={
        "topic": TOPIC, "origin": ORIGIN, "template_id": "request",
    }).status_code == 502


def test_unavailable_provider_and_inventory_are_explicit(configured, monkeypatch):
    def unavailable(_):
        raise URLError("unavailable")

    monkeypatch.setattr(topology, "_read_json", unavailable)
    listing = configured.get("/api/v1/synthetic/templates", params={"topic": TOPIC})
    assert listing.json() == {"templates": [], "errors": [f"Templates unavailable from {ORIGIN}"]}
    assert post(configured, request_body()).status_code == 503
    monkeypatch.setattr(api, "_discover_topics", lambda _: {"status": "unknown", "resources": []})
    assert post(configured, request_body()).status_code == 503


def test_rejects_disabled_nonlocal_unobserved_and_untrusted_requests(configured, monkeypatch):
    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", lambda: pytest.fail("unexpected publication"))
    monkeypatch.setenv("WORKBENCH_SYNTHETIC_PUBLISH_ENABLED", "false")
    assert post(configured, request_body()).status_code == 403
    monkeypatch.setenv("WORKBENCH_SYNTHETIC_PUBLISH_ENABLED", "true")
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "remote:8085")
    assert post(configured, request_body()).status_code == 503
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "pubsub:8085")
    assert post(configured, request_body(), Origin="http://evil.test").status_code == 403
    assert configured.post("/api/v1/synthetic/publish", json=request_body()).status_code == 403
    assert post(configured, {**request_body(), "topic": "projects/robe-local/topics/other"}).status_code == 404
    assert post(configured, {**request_body(), "origin": "http://unconfigured:8000"}).status_code == 404
    assert post(configured, {**request_body(), "template_id": "other"}).status_code == 404
    assert post(configured, request_body(), Host="service:8000").status_code == 403


def test_rejects_invalid_or_oversized_request_before_publication(configured, monkeypatch):
    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", lambda: pytest.fail("unexpected publication"))
    headers = {"X-Workbench-Intent": "synthetic-publication", "Content-Type": "application/json"}
    assert configured.post("/api/v1/synthetic/publish", content=b'{"message":NaN}', headers=headers).status_code == 400
    assert configured.post("/api/v1/synthetic/publish", content=b"x" * (synthetic.MESSAGE_LIMIT + 1), headers=headers).status_code == 413


def test_timeout_reports_unknown_acceptance(configured, monkeypatch):
    class TimedOut:
        def result(self, timeout):
            raise TimeoutError()

    class Publisher:
        transport = None

        def __init__(self):
            self.transport = self

        def publish(self, *_args, **_kwargs):
            return TimedOut()

        def close(self):
            pass

    monkeypatch.setattr(synthetic.pubsub_v1, "PublisherClient", Publisher)
    response = post(configured, request_body())
    assert response.status_code == 504
    assert "acceptance is unknown" in response.json()["detail"]
