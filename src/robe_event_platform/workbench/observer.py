from __future__ import annotations

import json
import logging
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

from google.api_core.exceptions import GoogleAPICallError, NotFound
from google.cloud import pubsub_v1

from robe_event_platform import telemetry
from robe_event_platform.local_config import LOCAL_EMULATOR_HOST, LOCAL_PROJECT_ID, require_local_pubsub

logger = logging.getLogger(__name__)

MAX_SESSIONS = 4
MAX_TOPICS_PER_SESSION = 8
MAX_MESSAGES_PER_SESSION = 200
MAX_MESSAGE_BYTES = 64 * 1024
SESSION_RETENTION = timedelta(hours=1)
OBSERVER_SUBSCRIPTION_PREFIX = "workbench-observer-"


class ObservationError(RuntimeError):
    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass
class CapturedMessage:
    capture_id: UUID
    topic: str
    message_id: str
    broker_published_at: str | None
    observed_at: datetime
    event_timestamp: str | None
    event_type: str | None
    identifiers: dict[str, str]
    attributes: dict[str, str]
    trace_id: str | None
    message_bytes: int
    data_omitted: bool
    raw_data: str | None

    def summary(self) -> dict[str, Any]:
        return {
            "capture_id": str(self.capture_id),
            "topic": self.topic,
            "message_id": self.message_id,
            "event_id": self.identifiers.get("event_id"),
            "event_type": self.event_type,
            "correlation_id": self.identifiers.get("correlation_id"),
            "causation_id": self.identifiers.get("causation_id"),
            "trace_id": self.trace_id,
            "identifiers": self.identifiers,
            "broker_published_at": self.broker_published_at,
            "event_timestamp": self.event_timestamp,
            "observed_at": self.observed_at.isoformat(),
            "message_bytes": self.message_bytes,
            "data_omitted": self.data_omitted,
        }

    def detail(self) -> dict[str, Any]:
        result = self.summary()
        result["attributes"] = self.attributes
        if self.raw_data is None:
            result.update({"message": None, "event_envelope": None, "synthetic_payload": None})
            return result
        try:
            message = json.loads(self.raw_data)
        except (json.JSONDecodeError, RecursionError):
            message = self.raw_data
        envelope = None
        payload = None
        if isinstance(message, dict):
            envelope = {key: value for key, value in message.items() if key != "payload"}
            payload = message.get("payload")
        result.update({
            "message": message,
            "event_envelope": envelope,
            "synthetic_payload": payload,
        })
        return result


@dataclass
class ObservationSession:
    session_id: UUID
    topics: list[str]
    started_at: datetime
    status: str
    subscriber: Any
    subscriptions: dict[str, str]
    owner: str = "developer"
    identifier_allowlist: frozenset[str] | None = None
    retain_payload: bool = True
    stop_event: threading.Event = field(default_factory=threading.Event)
    workers: list[threading.Thread] = field(default_factory=list)
    messages: deque[CapturedMessage] = field(
        default_factory=lambda: deque(maxlen=MAX_MESSAGES_PER_SESSION)
    )
    seen_message_ids: set[tuple[str, str]] = field(default_factory=set)
    received_count: int = 0
    filtered_count: int = 0
    unidentifiable_count: int = 0
    evicted_count: int = 0
    observation_error_count: int = 0
    stopped_at: datetime | None = None
    last_error: str | None = None

    def summary(self) -> dict[str, Any]:
        return {
            "session_id": str(self.session_id),
            "status": self.status,
            "topics": self.topics,
            "owner": self.owner,
            "started_at": self.started_at.isoformat(),
            "stopped_at": self.stopped_at.isoformat() if self.stopped_at else None,
            "captured_count": len(self.messages),
            "received_count": self.received_count,
            "filtered_count": self.filtered_count,
            "unidentifiable_count": self.unidentifiable_count,
            "evicted_count": self.evicted_count,
            "observation_error_count": self.observation_error_count,
            "last_error": self.last_error,
            "retention_seconds": int(SESSION_RETENTION.total_seconds()),
        }


def _timestamp(value: Any) -> str | None:
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, "ToDatetime"):
        return value.ToDatetime(tzinfo=timezone.utc).isoformat()
    return str(value) if value else None


def _identifiers(message: Any) -> tuple[dict[str, str], str | None, str | None]:
    if not isinstance(message, dict):
        return {}, None, None
    found: dict[str, str] = {}
    pending = [message]
    while pending:
        item = pending.pop()
        if isinstance(item, dict):
            for key, value in item.items():
                if isinstance(key, str) and (key == "id" or key.endswith("_id")) and isinstance(value, str):
                    found.setdefault(key, value)
                if isinstance(value, (dict, list)):
                    pending.append(value)
        elif isinstance(item, list):
            pending.extend(value for value in item if isinstance(value, (dict, list)))
    event_type = message.get("event_type")
    event_timestamp = message.get("occurred_at")
    return (
        found,
        event_type if isinstance(event_type, str) else None,
        event_timestamp if isinstance(event_timestamp, str) else None,
    )


def _captured_message(topic: str, received: Any, *, retain_payload: bool = True) -> CapturedMessage:
    message = received.message
    raw = bytes(message.data)
    data_omitted = len(raw) > MAX_MESSAGE_BYTES or not retain_payload
    raw_data: str | None = None
    identifiers: dict[str, str] = {}
    event_type = None
    event_timestamp = None
    if not data_omitted:
        try:
            raw_data = raw.decode("utf-8")
            value = json.loads(raw_data)
            identifiers, event_type, event_timestamp = _identifiers(value)
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
            raw_data = raw.decode("utf-8", errors="replace")
    elif len(raw) <= MAX_MESSAGE_BYTES:
        try:
            value = json.loads(raw.decode("utf-8"))
            identifiers, event_type, event_timestamp = _identifiers(value)
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
            pass
    attributes = {
        str(key): str(value)
        for key, value in getattr(message, "attributes", {}).items()
    }
    trace_id = telemetry.trace_id_from_attributes(attributes)
    return CapturedMessage(
        capture_id=uuid4(),
        topic=topic,
        message_id=str(getattr(message, "message_id", "")),
        broker_published_at=_timestamp(getattr(message, "publish_time", None)),
        observed_at=datetime.now(timezone.utc),
        event_timestamp=event_timestamp,
        event_type=event_type,
        identifiers=identifiers,
        attributes=attributes,
        trace_id=trace_id,
        message_bytes=len(raw),
        data_omitted=data_omitted,
        raw_data=raw_data,
    )


class ObservationManager:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._sessions: dict[UUID, ObservationSession] = {}
        self._starting = False

    def _prune_expired(self) -> None:
        cutoff = datetime.now(timezone.utc) - SESSION_RETENTION
        expired = [
            session_id
            for session_id, session in self._sessions.items()
            if session.status == "stopped" and session.stopped_at and session.stopped_at < cutoff
        ]
        for session_id in expired:
            del self._sessions[session_id]

    def _expire(self, session_id: UUID) -> None:
        with self._lock:
            session = self._sessions.get(session_id)
            if (
                session is not None
                and session.status == "stopped"
                and session.stopped_at is not None
                and session.stopped_at + SESSION_RETENTION <= datetime.now(timezone.utc)
            ):
                del self._sessions[session_id]

    def _session(self, session_id: UUID) -> ObservationSession:
        self._prune_expired()
        session = self._sessions.get(session_id)
        if session is None:
            raise ObservationError("Observation session was not found or has expired", 404)
        return session

    @staticmethod
    def _cleanup(subscriber: Any, paths: list[str]) -> list[str]:
        failed: list[str] = []
        for path in reversed(paths):
            try:
                subscriber.delete_subscription(
                    request={"subscription": path}, retry=None, timeout=3,
                )
            except NotFound:
                continue
            except (GoogleAPICallError, OSError):
                logger.exception("Could not delete Workbench observer subscription %s", path)
                failed.append(path)
        return failed

    def start(
        self,
        topics: list[str],
        *,
        owner: str = "developer",
        identifier_allowlist: set[str] | frozenset[str] | None = None,
        retain_payload: bool = True,
    ) -> dict[str, Any]:
        try:
            host, project = require_local_pubsub()
        except RuntimeError as error:
            raise ObservationError("Local Pub/Sub emulator configuration is unavailable", 503) from error
        if host != LOCAL_EMULATOR_HOST or project != LOCAL_PROJECT_ID:
            raise ObservationError("Message observation is restricted to the local emulator", 403)
        if not topics or len(topics) > MAX_TOPICS_PER_SESSION or len(set(topics)) != len(topics):
            raise ObservationError(
                f"Select between one and {MAX_TOPICS_PER_SESSION} distinct discovered topics", 400,
            )
        if owner not in {"developer", "performance_benchmark"}:
            raise ObservationError("The observer owner is invalid", 400)
        if identifier_allowlist is not None and (
            not identifier_allowlist
            or any(not isinstance(value, str) or not value or len(value) > 512 for value in identifier_allowlist)
        ):
            raise ObservationError("The observer identifier allowlist is invalid", 400)
        topic_prefix = f"projects/{LOCAL_PROJECT_ID}/topics/"
        if any(not topic.startswith(topic_prefix) or not topic[len(topic_prefix):] for topic in topics):
            raise ObservationError("Only discovered topics in the local emulator can be observed", 400)

        with self._lock:
            self._prune_expired()
            if self._starting or any(session.status != "stopped" for session in self._sessions.values()):
                raise ObservationError("Stop the active observation session before starting another", 409)
            if len(self._sessions) >= MAX_SESSIONS:
                raise ObservationError("Clear a retained session before starting another", 409)
            self._starting = True
            session_id = uuid4()

        subscriber = None
        created_paths: list[str] = []
        session: ObservationSession | None = None
        try:
            subscriber = pubsub_v1.SubscriberClient()
            subscriptions: dict[str, str] = {}
            for index, topic in enumerate(topics):
                name = f"{OBSERVER_SUBSCRIPTION_PREFIX}{session_id.hex}-{index}"
                path = subscriber.subscription_path(project, name)
                subscription = {
                    "name": path,
                    "topic": topic,
                    "ack_deadline_seconds": 30,
                    "message_retention_duration": {"seconds": 600},
                    "expiration_policy": {"ttl": {"seconds": 3600}},
                }
                subscriber.create_subscription(
                    request=subscription, retry=None, timeout=5,
                )
                created_paths.append(path)
                subscriptions[topic] = path

            session = ObservationSession(
                session_id=session_id,
                topics=list(topics),
                started_at=datetime.now(timezone.utc),
                status="starting",
                subscriber=subscriber,
                subscriptions=subscriptions,
                owner=owner,
                identifier_allowlist=(
                    frozenset(identifier_allowlist) if identifier_allowlist is not None else None
                ),
                retain_payload=retain_payload,
            )
            with self._lock:
                self._sessions[session_id] = session
            for topic, path in subscriptions.items():
                worker = threading.Thread(
                    target=self._consume,
                    args=(session_id, topic, path),
                    daemon=True,
                    name=f"workbench-observer-{session_id.hex[:8]}",
                )
                session.workers.append(worker)
                worker.start()
            with self._lock:
                session.status = "running"
                self._starting = False
                return session.summary()
        except (GoogleAPICallError, OSError, RuntimeError):
            if session is not None:
                session.stop_event.set()
                for worker in session.workers:
                    if worker.ident is not None:
                        worker.join(timeout=2)
            failed = self._cleanup(subscriber, created_paths) if subscriber is not None else []
            if subscriber is not None and not failed:
                subscriber.close()
            with self._lock:
                self._sessions.pop(session_id, None)
                self._starting = False
            logger.exception("Could not start Workbench observation session")
            if failed:
                raise ObservationError(
                    "Could not start observation; cleanup of a Workbench observer subscription is pending",
                    503,
                )
            raise ObservationError("Could not establish local observer subscriptions", 503)
        except BaseException:
            if session is not None:
                session.stop_event.set()
                for worker in session.workers:
                    if worker.ident is not None:
                        worker.join(timeout=2)
            if subscriber is not None:
                self._cleanup(subscriber, created_paths)
                subscriber.close()
            with self._lock:
                self._sessions.pop(session_id, None)
                self._starting = False
            raise

    def _set_error(self, session_id: UUID, message: str | None) -> None:
        with self._lock:
            session = self._sessions.get(session_id)
            if session is not None:
                session.last_error = message
                if message is not None:
                    session.observation_error_count += 1

    def _consume(self, session_id: UUID, topic: str, path: str) -> None:
        while True:
            with self._lock:
                session = self._sessions.get(session_id)
            if session is None or session.stop_event.is_set():
                return
            try:
                response = session.subscriber.pull(
                    request={"subscription": path, "max_messages": 10},
                    retry=None,
                    timeout=1,
                )
            except (GoogleAPICallError, OSError):
                logger.exception("Could not pull from Workbench observer subscription %s", path)
                self._set_error(session_id, "A local observer subscription is temporarily unavailable")
                session.stop_event.wait(1)
                continue
            self._set_error(session_id, None)
            for received in response.received_messages:
                captured = _captured_message(topic, received, retain_payload=session.retain_payload)
                message_key = (topic, captured.message_id)
                with self._lock:
                    current = self._sessions.get(session_id)
                    if current is None:
                        return
                    if message_key not in current.seen_message_ids:
                        allowed = current.identifier_allowlist is None or bool(
                            current.identifier_allowlist.intersection(captured.identifiers.values())
                        )
                        if not allowed:
                            current.filtered_count += 1
                            if (
                                not captured.identifiers
                                or captured.message_bytes > MAX_MESSAGE_BYTES
                            ):
                                current.unidentifiable_count += 1
                        else:
                            if len(current.messages) == MAX_MESSAGES_PER_SESSION:
                                discarded = current.messages.popleft()
                                current.seen_message_ids.discard((discarded.topic, discarded.message_id))
                                current.evicted_count += 1
                            current.messages.append(captured)
                            current.seen_message_ids.add(message_key)
                            current.received_count += 1
                try:
                    session.subscriber.acknowledge(
                        request={"subscription": path, "ack_ids": [received.ack_id]},
                        retry=None,
                        timeout=3,
                    )
                except (GoogleAPICallError, OSError):
                    logger.exception("Could not acknowledge Workbench observer message")
                    self._set_error(session_id, "A captured message is awaiting observer acknowledgment")

    def list_sessions(self) -> dict[str, Any]:
        with self._lock:
            self._prune_expired()
            sessions = sorted(
                self._sessions.values(), key=lambda session: session.started_at, reverse=True,
            )
            return {"sessions": [session.summary() for session in sessions]}

    def stop(self, session_id: UUID, *, owner: str | None = None) -> dict[str, Any]:
        with self._lock:
            session = self._session(session_id)
            if session.owner != "developer" and owner != session.owner:
                raise ObservationError("This observation session is managed by its owning Workbench feature", 409)
            if session.status == "stopped":
                return session.summary()
            session.status = "stopping"
            session.stop_event.set()
            workers = list(session.workers)
        deadline = time.monotonic() + 4
        for worker in workers:
            worker.join(max(0, deadline - time.monotonic()))
        if any(worker.is_alive() for worker in workers):
            with self._lock:
                session.status = "cleanup_required"
                session.last_error = "Observer workers have not stopped; subscriptions were retained"
            raise ObservationError(session.last_error, 503)

        paths = list(session.subscriptions.values())
        failed = self._cleanup(session.subscriber, paths)
        if failed:
            with self._lock:
                session.status = "cleanup_required"
                session.last_error = "One or more Workbench observer subscriptions could not be removed"
            raise ObservationError(session.last_error, 503)
        session.subscriber.close()
        with self._lock:
            session.status = "stopped"
            session.stopped_at = datetime.now(timezone.utc)
            session.last_error = None
            session.subscriptions.clear()
            result = session.summary()
        expiry = threading.Timer(
            SESSION_RETENTION.total_seconds(), self._expire, args=(session_id,),
        )
        expiry.daemon = True
        expiry.start()
        return result

    def clear(self, session_id: UUID, *, owner: str | None = None) -> dict[str, str]:
        with self._lock:
            session = self._session(session_id)
            if session.owner != "developer" and owner != session.owner:
                raise ObservationError("This observation session is managed by its owning Workbench feature", 409)
            if session.status != "stopped":
                raise ObservationError("Stop the session and remove its observer resources before clearing it", 409)
            del self._sessions[session_id]
            return {"session_id": str(session_id), "status": "cleared"}

    def messages(
        self,
        session_id: UUID,
        *,
        identifier: str | None = None,
        topic: str | None = None,
        event_type: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        with self._lock:
            session = self._session(session_id)
            rows = list(session.messages)
            summary = session.summary()
        if identifier:
            rows = [
                row for row in rows
                if (
                    identifier == row.message_id
                    or identifier == row.trace_id
                    or identifier in row.identifiers.values()
                )
            ]
        if topic:
            rows = [row for row in rows if topic == row.topic]
        if event_type:
            rows = [row for row in rows if event_type == row.event_type]
        rows.sort(key=lambda row: row.observed_at, reverse=True)
        return {
            "session": summary,
            "messages": [row.summary() for row in rows[:limit]],
        }

    def message(self, session_id: UUID, capture_id: UUID) -> dict[str, Any]:
        with self._lock:
            session = self._session(session_id)
            row = next((item for item in session.messages if item.capture_id == capture_id), None)
        if row is None:
            raise ObservationError("Captured message was not found or has expired", 404)
        return row.detail()

    def close(self) -> None:
        with self._lock:
            sessions = [
                (session.session_id, session.owner) for session in self._sessions.values()
                if session.status != "stopped"
            ]
        for session_id, owner in sessions:
            try:
                self.stop(session_id, owner=owner)
            except ObservationError:
                logger.exception("Could not clean up Workbench observation session %s", session_id)


observation_manager = ObservationManager()
