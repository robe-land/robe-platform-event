from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID

from fastapi.testclient import TestClient
import pytest

from robe_event_platform.local_config import LOCAL_EMULATOR_HOST, LOCAL_PROJECT_ID
from robe_event_platform.workbench import api, observer

REQUEST_TOPIC = "projects/robe-local/topics/communication-email-retrieval-requests"
EVENT_TOPIC = "projects/robe-local/topics/communication-email-retrieved"
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
TRACEPARENT = f"00-{TRACE_ID}-00f067aa0ba902b7-01"
EVENT = {
    "event_id": "4ba681cb-3a4b-4dd0-a81e-817825b12368",
    "event_type": "communication.email.retrieved",
    "occurred_at": "2026-11-27T14:00:00+00:00",
    "correlation_id": "request-event-1",
    "causation_id": "request-event-1",
    "payload": {
        "email_identity": {
            "provider": "gmail",
            "source_account_id": "synthetic-account-001",
            "source_message_id": "gmail-fixture-001",
        },
        "body_text": "Synthetic email body",
    },
}


class FakeSubscriber:
    def __init__(self) -> None:
        self.created: list[dict] = []
        self.deleted: list[str] = []
        self.acknowledged: list[dict] = []
        self.acknowledged_event = threading.Event()
        self._message_delivered = False

    @staticmethod
    def subscription_path(project: str, name: str) -> str:
        return f"projects/{project}/subscriptions/{name}"

    def create_subscription(self, *, request, **_):
        self.created.append(request)

    def pull(self, *, request, **_):
        assert "subscription" in request and "topic" not in request
        if not self._message_delivered:
            self._message_delivered = True
            message = SimpleNamespace(
                data=json.dumps(EVENT).encode(),
                message_id="broker-message-7",
                publish_time=datetime(2026, 11, 27, 14, tzinfo=timezone.utc),
                attributes={"trace_hint": "synthetic", "traceparent": TRACEPARENT},
            )
            return SimpleNamespace(received_messages=[
                SimpleNamespace(message=message, ack_id="observer-ack-7"),
            ])
        threading.Event().wait(0.005)
        return SimpleNamespace(received_messages=[])

    def acknowledge(self, *, request, **_):
        self.acknowledged.append(request)
        self.acknowledged_event.set()

    def delete_subscription(self, *, request, **_):
        self.deleted.append(request["subscription"])

    def close(self):
        pass


def test_observer_uses_and_acknowledges_only_its_own_subscriptions(monkeypatch) -> None:
    subscriber = FakeSubscriber()
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", LOCAL_EMULATOR_HOST)
    monkeypatch.setenv("PUBSUB_PROJECT_ID", LOCAL_PROJECT_ID)
    monkeypatch.setattr(observer.pubsub_v1, "SubscriberClient", lambda: subscriber)
    manager = observer.ObservationManager()

    started = manager.start([REQUEST_TOPIC, EVENT_TOPIC])
    session_id = UUID(started["session_id"])
    owned_paths = {item["name"] for item in subscriber.created}

    assert len(owned_paths) == 2
    assert all("/subscriptions/workbench-observer-" in path for path in owned_paths)
    assert all(item["topic"] in {REQUEST_TOPIC, EVENT_TOPIC} for item in subscriber.created)
    assert subscriber.acknowledged_event.wait(timeout=2)
    assert all(item["subscription"] in owned_paths for item in subscriber.acknowledged)

    messages = manager.messages(session_id)["messages"]
    assert len(messages) == 1
    assert messages[0]["message_id"] == "broker-message-7"
    assert messages[0]["event_id"] == EVENT["event_id"]
    assert messages[0]["correlation_id"] == EVENT["correlation_id"]
    assert messages[0]["trace_id"] == TRACE_ID
    assert manager.messages(session_id, identifier="gmail-fixture-001")["messages"] == messages
    assert manager.messages(session_id, identifier=TRACE_ID)["messages"] == messages

    detail = manager.message(session_id, UUID(messages[0]["capture_id"]))
    assert detail["broker_published_at"] == "2026-11-27T14:00:00+00:00"
    assert detail["event_timestamp"] == EVENT["occurred_at"]
    assert detail["observed_at"] != detail["event_timestamp"]
    assert detail["event_envelope"]["event_id"] == EVENT["event_id"]
    assert detail["synthetic_payload"] == EVENT["payload"]
    assert detail["attributes"] == {"trace_hint": "synthetic", "traceparent": TRACEPARENT}

    stopped = manager.stop(session_id)
    assert stopped["status"] == "stopped"
    assert set(subscriber.deleted) == owned_paths


def test_observer_ignores_malformed_trace_context() -> None:
    received = SimpleNamespace(
        message=SimpleNamespace(
            data=json.dumps(EVENT).encode(),
            message_id="malformed-trace-message",
            publish_time=None,
            attributes={"traceparent": "not-a-trace-context"},
        ),
    )

    captured = observer._captured_message(REQUEST_TOPIC, received)

    assert captured.trace_id is None
    assert captured.identifiers["event_id"] == EVENT["event_id"]


def test_large_message_data_is_omitted_but_capture_metadata_is_retained() -> None:
    received = SimpleNamespace(
        message=SimpleNamespace(
            data=b"x" * (observer.MAX_MESSAGE_BYTES + 1),
            message_id="large-message",
            publish_time=None,
            attributes={},
        ),
    )

    captured = observer._captured_message(REQUEST_TOPIC, received)

    assert captured.data_omitted is True
    assert captured.message_bytes == observer.MAX_MESSAGE_BYTES + 1
    assert captured.raw_data is None
    assert captured.detail()["message"] is None


def test_experiment_observer_retains_allowlisted_metadata_without_payload(monkeypatch) -> None:
    subscriber = FakeSubscriber()
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", LOCAL_EMULATOR_HOST)
    monkeypatch.setenv("PUBSUB_PROJECT_ID", LOCAL_PROJECT_ID)
    monkeypatch.setattr(observer.pubsub_v1, "SubscriberClient", lambda: subscriber)
    manager = observer.ObservationManager()

    started = manager.start(
        [REQUEST_TOPIC, EVENT_TOPIC],
        identifier_allowlist={"request-event-1"},
        retain_payload=False,
    )
    session_id = UUID(started["session_id"])
    assert subscriber.acknowledged_event.wait(timeout=2)

    result = manager.messages(session_id)
    assert len(result["messages"]) == 1
    assert result["session"]["filtered_count"] == 0
    detail = manager.message(session_id, UUID(result["messages"][0]["capture_id"]))
    assert detail["data_omitted"] is True
    assert detail["message"] is None
    assert detail["identifiers"]["correlation_id"] == "request-event-1"
    manager.stop(session_id)


def test_experiment_observer_discards_unallowlisted_messages(monkeypatch) -> None:
    subscriber = FakeSubscriber()
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", LOCAL_EMULATOR_HOST)
    monkeypatch.setenv("PUBSUB_PROJECT_ID", LOCAL_PROJECT_ID)
    monkeypatch.setattr(observer.pubsub_v1, "SubscriberClient", lambda: subscriber)
    manager = observer.ObservationManager()

    started = manager.start([REQUEST_TOPIC], identifier_allowlist={"other-transaction"})
    session_id = UUID(started["session_id"])
    assert subscriber.acknowledged_event.wait(timeout=2)

    result = manager.messages(session_id)
    assert result["messages"] == []
    assert result["session"]["filtered_count"] == 1
    assert result["session"]["received_count"] == 0
    manager.stop(session_id)


def test_benchmark_owned_observation_requires_owner_for_stop_and_clear(monkeypatch) -> None:
    subscriber = FakeSubscriber()
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", LOCAL_EMULATOR_HOST)
    monkeypatch.setenv("PUBSUB_PROJECT_ID", LOCAL_PROJECT_ID)
    monkeypatch.setattr(observer.pubsub_v1, "SubscriberClient", lambda: subscriber)
    manager = observer.ObservationManager()

    started = manager.start([REQUEST_TOPIC], owner="performance_benchmark")
    session_id = UUID(started["session_id"])
    assert subscriber.acknowledged_event.wait(timeout=2)

    with pytest.raises(observer.ObservationError) as error:
        manager.stop(session_id)
    assert error.value.status_code == 409
    with pytest.raises(observer.ObservationError) as error:
        manager.clear(session_id)
    assert error.value.status_code == 409
    assert manager.stop(session_id, owner="performance_benchmark")["status"] == "stopped"
    assert manager.clear(session_id, owner="performance_benchmark")["status"] == "cleared"


def test_start_requires_confirmation_and_only_discovered_local_topics(monkeypatch) -> None:
    monkeypatch.setattr(
        api, "require_local_pubsub", lambda: (LOCAL_EMULATOR_HOST, LOCAL_PROJECT_ID),
    )
    monkeypatch.setattr(api, "_discover_topics", lambda _: {
        "status": "available", "resources": [{"name": REQUEST_TOPIC}],
    })
    started: list[list[str]] = []

    class Manager:
        def start(self, topics):
            started.append(topics)
            return {"status": "running", "topics": topics}

    monkeypatch.setattr(api, "observation_manager", Manager())
    client = TestClient(api.app)
    payload = {"topics": [REQUEST_TOPIC], "synthetic_data_confirmed": False}
    assert client.post("/api/v1/observation-sessions", json=payload).status_code == 400

    payload["synthetic_data_confirmed"] = True
    payload["topics"] = [EVENT_TOPIC]
    assert client.post("/api/v1/observation-sessions", json=payload).status_code == 404
    assert started == []

    payload["topics"] = [REQUEST_TOPIC]
    response = client.post("/api/v1/observation-sessions", json=payload)
    assert response.status_code == 200
    assert response.json() == {"status": "running", "topics": [REQUEST_TOPIC]}
    assert started == [[REQUEST_TOPIC]]


def test_start_rejects_non_local_emulator_before_creating_observers(monkeypatch) -> None:
    monkeypatch.setattr(api, "require_local_pubsub", lambda: ("remote.example:8085", LOCAL_PROJECT_ID))
    monkeypatch.setattr(api, "_discover_topics", lambda _: pytest.fail("unexpected topic discovery"))
    client = TestClient(api.app)

    response = client.post("/api/v1/observation-sessions", json={
        "topics": [REQUEST_TOPIC], "synthetic_data_confirmed": True,
    })

    assert response.status_code == 403
