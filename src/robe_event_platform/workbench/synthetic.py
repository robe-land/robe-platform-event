from __future__ import annotations

import json
import logging
import os
import time
from concurrent.futures import TimeoutError as FutureTimeout
from datetime import datetime, timezone
from typing import Any
from urllib.error import URLError
from urllib.parse import urlsplit

from fastapi import HTTPException, Request
from google.api_core.exceptions import GoogleAPICallError
from google.cloud import pubsub_v1
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import SchemaError, ValidationError
from referencing import Registry
from referencing.exceptions import Unresolvable
from opentelemetry.trace import SpanKind

from robe_event_platform.local_config import LOCAL_PROJECT_ID, require_local_pubsub
from robe_event_platform import telemetry
from robe_event_platform.workbench import topology

logger = logging.getLogger(__name__)
MESSAGE_LIMIT = 64 * 1024
BENCHMARK_PREPARATION_TIMEOUT_SECONDS = 30


def require_enabled() -> None:
    if os.environ.get("WORKBENCH_SYNTHETIC_PUBLISH_ENABLED") != "true":
        raise HTTPException(status_code=403, detail="Synthetic publication is disabled")
    try:
        require_local_pubsub()
    except RuntimeError as error:
        logger.warning("Synthetic publication blocked: %s", error)
        raise HTTPException(status_code=503, detail="Local emulator configuration unavailable") from error


def require_browser_intent(request: Request, intent: str = "synthetic-publication") -> None:
    if request.headers.get("x-workbench-intent") != intent:
        raise HTTPException(status_code=403, detail=f"Explicit {intent} intent required")
    if request.url.hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise HTTPException(status_code=403, detail="Publication requires a loopback host")
    origin = request.headers.get("origin")
    if origin:
        parsed = urlsplit(origin)
        if parsed.scheme != "http" or parsed.netloc != request.headers.get("host") or parsed.path:
            raise HTTPException(status_code=403, detail="Publication origin is not the local Workbench")


def _observed_topic(topic: str, inventory: dict[str, Any]) -> None:
    if inventory["status"] != "available":
        raise HTTPException(status_code=503, detail="Local topic discovery unavailable")
    if not topic.startswith(f"projects/{LOCAL_PROJECT_ID}/topics/") or not any(
        item["name"] == topic for item in inventory["resources"]
    ):
        raise HTTPException(status_code=404, detail="Topic is not observed in the local emulator")


def _templates(descriptor: dict[str, Any]) -> list[dict[str, str]]:
    messaging = descriptor["messaging"]
    declarations = messaging.get("synthetic_templates", [])
    if not isinstance(declarations, list):
        raise ValueError("synthetic_templates must be an array")
    declared_topics = {item["id"] for item in messaging["topics"]}
    ids: set[str] = set()
    result = []
    for item in declarations:
        if not isinstance(item, dict):
            raise ValueError("synthetic template must be an object")
        template_id = topology._nonempty(item.get("id"), "template.id")
        name = topology._nonempty(item.get("name"), "template.name")
        topic_id = topology._nonempty(item.get("topic_id"), "template.topic_id")
        if "/" in template_id or template_id in ids or topic_id not in declared_topics:
            raise ValueError("template ids must be unique and topics must be declared")
        result.append({
            "id": template_id,
            "name": name,
            "topic_id": topic_id,
            "template_path": topology._relative_path(item.get("template_path")),
            "contract_path": topology._relative_path(item.get("contract_path")),
        })
        ids.add(template_id)
    return result


def _descriptor(origin: str) -> dict[str, Any]:
    try:
        return topology._validate_descriptor(
            topology._read_json(f"{origin}{topology.DESCRIPTOR_PATH}")
        )
    except (URLError, TimeoutError, OSError, ValueError, UnicodeError) as error:
        logger.warning("Synthetic template provider %s unavailable: %s", origin, error)
        raise HTTPException(status_code=503, detail=f"Service descriptor unavailable: {origin}") from error


def _resolve(origin: str, template_id: str, topic: str) -> dict[str, str]:
    if origin not in topology._service_urls():
        raise HTTPException(status_code=404, detail="Template provider is not configured")
    descriptor = _descriptor(origin)
    return _resolve_from_descriptor(origin, template_id, topic, descriptor)


def _resolve_from_descriptor(
    origin: str, template_id: str, topic: str, descriptor: dict[str, Any],
) -> dict[str, str]:
    if descriptor["messaging"]["project_id"] != LOCAL_PROJECT_ID:
        raise HTTPException(status_code=404, detail="Template is not declared for the local project")
    try:
        templates = _templates(descriptor)
    except ValueError as error:
        logger.warning("Invalid synthetic templates from %s: %s", origin, error)
        raise HTTPException(status_code=502, detail="Invalid service template declaration") from error
    for item in templates:
        if item["id"] == template_id and topic == f"projects/{LOCAL_PROJECT_ID}/topics/{item['topic_id']}":
            return item
    raise HTTPException(status_code=404, detail="Template is not declared for this topic")


def prepare_benchmark(
    origin: str,
    template_id: str,
    topic: str,
    count: int,
    inventory: dict[str, Any],
) -> dict[str, Any]:
    require_enabled()
    _observed_topic(topic, inventory)
    if origin not in topology._service_urls():
        raise HTTPException(status_code=404, detail="Template provider is not configured")
    descriptor = _descriptor(origin)
    item = _resolve_from_descriptor(origin, template_id, topic, descriptor)
    template = next(
        declaration for declaration in descriptor["messaging"]["synthetic_templates"]
        if declaration["id"] == template_id
    )
    outputs = template.get("benchmark_outputs")
    if not isinstance(outputs, list) or not 1 <= len(outputs) <= 8:
        raise HTTPException(status_code=422, detail="Template must declare benchmark output types")
    published_topics = {
        declaration["id"]
        for declaration in descriptor["messaging"]["topics"]
        if declaration["role"] == "publishes"
    }
    output_event_types: dict[str, list[str]] = {}
    for output in outputs:
        if not isinstance(output, dict):
            raise HTTPException(status_code=422, detail="Invalid benchmark output declaration")
        topic_id, event_type = output.get("topic_id"), output.get("event_type")
        if (
            not isinstance(topic_id, str)
            or topic_id not in published_topics
            or not isinstance(event_type, str)
            or not event_type.strip()
        ):
            raise HTTPException(status_code=422, detail="Invalid benchmark output declaration")
        output_topic = f"projects/{LOCAL_PROJECT_ID}/topics/{topic_id}"
        if output_topic == topic:
            raise HTTPException(status_code=422, detail="Benchmark output must differ from its request topic")
        output_event_types.setdefault(output_topic, []).append(event_type)
    output_topics = list(output_event_types)
    for output_topic in output_topics:
        _observed_topic(output_topic, inventory)
    if len(set([topic, *output_topics])) > 8:
        raise HTTPException(status_code=422, detail="Service benchmark exceeds the observer topic limit")

    schema = _service_json(origin, item["contract_path"])
    messages: list[dict[str, Any]] = []
    event_ids: set[str] = set()
    correlation_ids: set[str] = set()
    preparation_deadline = time.monotonic() + BENCHMARK_PREPARATION_TIMEOUT_SECONDS
    for _ in range(count):
        if time.monotonic() >= preparation_deadline:
            raise HTTPException(status_code=504, detail="Service benchmark template preparation timed out")
        message = _service_json(origin, item["template_path"])
        try:
            _validate_contract(schema, message)
        except HTTPException as error:
            if error.status_code == 422:
                raise HTTPException(
                    status_code=502, detail="Service benchmark template does not match its contract",
                ) from error
            raise
        event_id = message.get("event_id")
        correlation_id = message.get("correlation_id")
        if (
            not isinstance(event_id, str)
            or not event_id
            or event_id in event_ids
            or not isinstance(correlation_id, str)
            or not correlation_id
            or correlation_id in correlation_ids
        ):
            raise HTTPException(
                status_code=502, detail="Service benchmark templates must generate unique event and correlation IDs",
            )
        event_ids.add(event_id)
        correlation_ids.add(correlation_id)
        messages.append(message)
    return {
        "messages": messages,
        "output_topics": output_topics,
        "output_event_types": output_event_types,
    }


def list_templates(topic: str, inventory: dict[str, Any]) -> dict[str, Any]:
    require_enabled()
    _observed_topic(topic, inventory)
    templates: list[dict[str, str]] = []
    errors: list[str] = []
    for origin in topology._service_urls():
        try:
            descriptor = _descriptor(origin)
            if descriptor["messaging"]["project_id"] != LOCAL_PROJECT_ID:
                continue
            output_topics = [
                f"projects/{LOCAL_PROJECT_ID}/topics/{item['id']}"
                for item in descriptor["messaging"]["topics"]
                if item["role"] == "publishes"
            ]
            for item in _templates(descriptor):
                if topic == f"projects/{LOCAL_PROJECT_ID}/topics/{item['topic_id']}":
                    templates.append({
                        "id": item["id"], "name": item["name"], "origin": origin,
                        "service": descriptor["service"]["name"], "output_topics": output_topics,
                    })
        except (HTTPException, ValueError) as error:
            logger.warning("Cannot list synthetic templates from %s: %s", origin, error)
            errors.append(f"Templates unavailable from {origin}")
    return {"templates": templates, "errors": errors}


def _service_json(origin: str, path: str) -> dict[str, Any]:
    try:
        return topology._read_json(f"{origin}{path}")
    except (URLError, TimeoutError, OSError, ValueError, UnicodeError) as error:
        logger.warning("Synthetic template resource unavailable from %s: %s", origin, error)
        raise HTTPException(status_code=502, detail="Service template or contract unavailable") from error


def get_template(origin: str, template_id: str, topic: str, inventory: dict[str, Any]) -> dict[str, Any]:
    require_enabled()
    _observed_topic(topic, inventory)
    item = _resolve(origin, template_id, topic)
    message = _service_json(origin, item["template_path"])
    if "payload" not in message:
        raise HTTPException(status_code=502, detail="Service template has no payload")
    try:
        _validate_contract(_service_json(origin, item["contract_path"]), message)
    except HTTPException as error:
        if error.status_code == 422:
            raise HTTPException(status_code=502, detail="Service template does not match its contract") from error
        raise
    return message


def _validate_contract(schema: dict[str, Any], message: dict[str, Any]) -> None:
    if schema.get("$schema") != "https://json-schema.org/draft/2020-12/schema":
        raise HTTPException(status_code=502, detail="Unsupported service contract schema")
    try:
        Draft202012Validator.check_schema(schema)
        Draft202012Validator(schema, format_checker=FormatChecker(), registry=Registry()).validate(message)
    except SchemaError as error:
        logger.warning("Invalid service contract: %s", error.message)
        raise HTTPException(status_code=502, detail="Invalid service contract") from error
    except Unresolvable as error:
        logger.warning("Service contract reference cannot be resolved locally: %s", error)
        raise HTTPException(status_code=502, detail="Service contract contains an unresolved reference") from error
    except ValidationError as error:
        path = ".".join(str(part) for part in error.absolute_path) or "message"
        raise HTTPException(status_code=422, detail=f"{path}: {error.message}") from error


def publish(
    origin: str, template_id: str, topic: str, message: dict[str, Any], inventory: dict[str, Any],
) -> dict[str, Any]:
    require_enabled()
    _observed_topic(topic, inventory)
    item = _resolve(origin, template_id, topic)
    schema = _service_json(origin, item["contract_path"])
    _validate_contract(schema, message)
    result = _publish_prevalidated_message(topic, message)
    return {
        key: result[key]
        for key in ("status", "topic", "message_id", "event_id", "correlation_id", "causation_id")
    }


def _new_publisher_client() -> pubsub_v1.PublisherClient:
    require_enabled()
    return pubsub_v1.PublisherClient()


def _publish_prevalidated_message(
    topic: str, message: dict[str, Any], publisher: pubsub_v1.PublisherClient | None = None,
) -> dict[str, Any]:
    require_enabled()
    try:
        data = json.dumps(message, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (ValueError, UnicodeError, RecursionError) as error:
        raise HTTPException(status_code=400, detail="Message is not valid finite JSON") from error
    if len(data) > MESSAGE_LIMIT:
        raise HTTPException(status_code=413, detail="Message exceeds the size limit")
    owns_publisher = publisher is None
    accepted_at: datetime | None = None
    try:
        if publisher is None:
            publisher = _new_publisher_client()
        with telemetry.get_tracer(__name__).start_as_current_span(
            "messaging.publish",
            kind=SpanKind.PRODUCER,
            attributes={
                "messaging.system": "gcp_pubsub",
                "messaging.destination.name": topic.rsplit("/", 1)[-1],
                "messaging.operation.type": "publish",
                "event.type": message.get("event_type", ""),
            },
            record_exception=False,
        ) as span:
            span_context = span.get_span_context()
            trace_id = f"{span_context.trace_id:032x}" if span_context.is_valid else None
            started = time.perf_counter()
            message_id = publisher.publish(
                topic, data, retry=None, timeout=5, **telemetry.inject_trace_context(),
            ).result(timeout=6)
            publish_latency_ms = (time.perf_counter() - started) * 1000
            accepted_at = datetime.now(timezone.utc)
    except FutureTimeout as error:
        logger.warning("Synthetic publication outcome unknown for %s", topic)
        raise HTTPException(
            status_code=504,
            detail="Broker response timed out; acceptance is unknown. Do not retry blindly.",
        ) from error
    except (GoogleAPICallError, OSError) as error:
        logger.exception("Synthetic publication failed for %s", topic)
        raise HTTPException(
            status_code=502, detail="Broker acceptance could not be confirmed; do not retry blindly.",
        ) from error
    finally:
        if owns_publisher and publisher is not None:
            publisher.transport.close()
    if accepted_at is None:
        raise RuntimeError("Broker acceptance timestamp is missing after publication")
    return {
        "status": "broker_accepted",
        "topic": topic,
        "message_id": message_id,
        "event_id": message.get("event_id"),
        "correlation_id": message.get("correlation_id"),
        "causation_id": message.get("causation_id"),
        "broker_accepted_at": accepted_at.isoformat(),
        "publish_latency_ms": publish_latency_ms,
        "trace_id": trace_id,
    }
