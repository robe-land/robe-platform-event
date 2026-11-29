from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID, uuid4

from fastapi import HTTPException

from robe_event_platform.workbench import observer, synthetic

logger = logging.getLogger(__name__)
MAX_EXPERIMENTS = 4
EXPERIMENT_RETENTION = timedelta(hours=1)
MAX_TRANSACTIONS = 100
MAX_RATE_PER_SECOND = 10
MAX_PUBLISHER_CONCURRENCY = 4
MAX_OBSERVATION_WINDOW_SECONDS = 60
JAEGER_QUERY_ORIGIN = "http://jaeger:16686"
JAEGER_QUERY_TIMEOUT_SECONDS = 1
JAEGER_RESPONSE_LIMIT = 1024 * 1024
TRACE_ID_PATTERN = re.compile(r"^[0-9a-f]{32}$")


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class BenchmarkError(RuntimeError):
    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _duration_percentiles(values: list[float]) -> dict[str, Any]:
    ordered = sorted(values)
    if not ordered:
        return {"sample_count": 0, "p50_ms": None, "p90_ms": None, "p95_ms": None}

    def percentile(fraction: float) -> float:
        position = (len(ordered) - 1) * fraction
        lower = int(position)
        upper = min(lower + 1, len(ordered) - 1)
        weight = position - lower
        return round(ordered[lower] * (1 - weight) + ordered[upper] * weight, 3)

    return {
        "sample_count": len(ordered),
        "p50_ms": percentile(0.50),
        "p90_ms": percentile(0.90),
        "p95_ms": percentile(0.95),
    }


@dataclass
class Transaction:
    event_id: str
    correlation_id: str
    publication_status: str = "not_started"
    publication_started_at: datetime | None = None
    broker_accepted_at: datetime | None = None
    message_id: str | None = None
    publish_latency_ms: float | None = None
    output_status: str = "not_observed"
    output_event_id: str | None = None
    output_event_type: str | None = None
    output_topic: str | None = None
    output_observed_at: datetime | None = None
    output_latency_ms: float | None = None
    trace_id: str | None = None
    duplicate_outputs: int = 0
    error: str | None = None

    def summary(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "correlation_id": self.correlation_id,
            "publication_status": self.publication_status,
            "publication_started_at": _iso(self.publication_started_at),
            "broker_accepted_at": _iso(self.broker_accepted_at),
            "message_id": self.message_id,
            "publish_latency_ms": round(self.publish_latency_ms, 3)
            if self.publish_latency_ms is not None else None,
            "output_status": self.output_status,
            "output_event_id": self.output_event_id,
            "output_event_type": self.output_event_type,
            "output_topic": self.output_topic,
            "output_observed_at": _iso(self.output_observed_at),
            "output_latency_ms": round(self.output_latency_ms, 3)
            if self.output_latency_ms is not None else None,
            "trace_id": self.trace_id,
            "duplicate_outputs": self.duplicate_outputs,
            "error": self.error,
        }


@dataclass
class Experiment:
    experiment_id: UUID
    origin: str
    template_id: str
    request_topic: str
    transaction_count: int
    target_rate_per_second: float
    publisher_concurrency: int
    observation_window_seconds: int
    synthetic_data_confirmed: bool
    created_at: datetime = field(default_factory=_now)
    status: str = "preparing"
    stop_requested: threading.Event = field(default_factory=threading.Event)
    thread: threading.Thread | None = None
    observer_session_id: UUID | None = None
    output_topics: list[str] = field(default_factory=list)
    output_event_types: dict[str, list[str]] = field(default_factory=dict)
    transactions: list[Transaction] = field(default_factory=list)
    results: dict[str, Any] | None = None
    started_at: datetime | None = None
    settled_at: datetime | None = None
    observation_ends_at: datetime | None = None
    error: str | None = None

    def summary(self) -> dict[str, Any]:
        result = {
            "experiment_id": str(self.experiment_id),
            "status": self.status,
            "template_id": self.template_id,
            "request_topic": self.request_topic,
            "output_topics": self.output_topics,
            "transaction_count": self.transaction_count,
            "target_rate_per_second": self.target_rate_per_second,
            "publisher_concurrency": self.publisher_concurrency,
            "observation_window_seconds": self.observation_window_seconds,
            "created_at": self.created_at.isoformat(),
            "started_at": _iso(self.started_at),
            "settled_at": _iso(self.settled_at),
            "observation_ends_at": _iso(self.observation_ends_at),
            "observer_session_id": str(self.observer_session_id) if self.observer_session_id else None,
            "error": self.error,
        }
        if self.results is not None:
            result["results"] = self.results
        return result


def _query_jaeger(trace_id: str) -> dict[str, Any]:
    if not TRACE_ID_PATTERN.fullmatch(trace_id):
        return {"status": "not_found", "spans": []}
    request = Request(
        f"{JAEGER_QUERY_ORIGIN}/api/traces/{trace_id}",
        headers={"Accept": "application/json"},
    )
    try:
        with build_opener(_NoRedirectHandler()).open(
            request, timeout=JAEGER_QUERY_TIMEOUT_SECONDS,
        ) as response:
            if response.status != 200:
                return {"status": "unavailable", "spans": []}
            raw = response.read(JAEGER_RESPONSE_LIMIT + 1)
        if len(raw) > JAEGER_RESPONSE_LIMIT:
            return {"status": "unavailable", "spans": []}
        document = json.loads(raw)
    except HTTPError as error:
        if error.code == 404:
            return {"status": "not_found", "spans": []}
        logger.info("Jaeger trace query unavailable for %s: %s", trace_id, error)
        return {"status": "unavailable", "spans": []}
    except (URLError, TimeoutError, OSError, ValueError, UnicodeError) as error:
        logger.info("Jaeger trace query unavailable for %s: %s", trace_id, error)
        return {"status": "unavailable", "spans": []}

    spans: list[dict[str, Any]] = []
    for trace in document.get("data", []) if isinstance(document, dict) else []:
        for span in trace.get("spans", []) if isinstance(trace, dict) else []:
            if (
                isinstance(span, dict)
                and isinstance(span.get("operationName"), str)
                and isinstance(span.get("duration"), (int, float))
                and span["duration"] >= 0
            ):
                spans.append({
                    "name": span["operationName"],
                    "duration_ms": float(span["duration"]) / 1000,
                })
                if len(spans) == 128:
                    break
        if len(spans) == 128:
            break
    return {"status": "available" if spans else "not_found", "spans": spans}


def _service_span_results(trace_ids: set[str]) -> dict[str, Any]:
    if not trace_ids:
        return {
            "status": "missing_trace_context",
            "trace_count": 0,
            "found_trace_count": 0,
            "not_found_trace_count": 0,
            "unavailable_trace_count": 0,
            "spans": {},
        }
    trace_results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(8, len(trace_ids))) as executor:
        futures = [executor.submit(_query_jaeger, trace_id) for trace_id in sorted(trace_ids)]
        for future in futures:
            trace_results.append(future.result())
    spans_by_name: dict[str, list[float]] = {}
    found = sum(result["status"] == "available" for result in trace_results)
    not_found = sum(result["status"] == "not_found" for result in trace_results)
    unavailable = sum(result["status"] == "unavailable" for result in trace_results)
    for result in trace_results:
        for span in result["spans"]:
            spans_by_name.setdefault(span["name"], []).append(span["duration_ms"])
    status = (
        "available" if found and not unavailable
        else "partial" if found
        else "unavailable" if unavailable
        else "not_found"
    )
    return {
        "status": status,
        "trace_count": len(trace_ids),
        "found_trace_count": found,
        "not_found_trace_count": not_found,
        "unavailable_trace_count": unavailable,
        "spans": {
            name: _duration_percentiles(durations)
            for name, durations in sorted(spans_by_name.items())
        },
    }


class BenchmarkManager:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._experiments: dict[UUID, Experiment] = {}

    def _prune(self) -> None:
        cutoff = _now() - EXPERIMENT_RETENTION
        expired = [
            experiment_id
            for experiment_id, experiment in self._experiments.items()
            if experiment.status in {"completed", "stopped", "failed"}
            and experiment.created_at < cutoff
        ]
        for experiment_id in expired:
            del self._experiments[experiment_id]

    def _experiment(self, experiment_id: UUID) -> Experiment:
        self._prune()
        experiment = self._experiments.get(experiment_id)
        if experiment is None:
            raise BenchmarkError("Performance experiment was not found or has expired", 404)
        return experiment

    @staticmethod
    def require_enabled() -> None:
        if os.environ.get("WORKBENCH_SYNTHETIC_BENCHMARK_ENABLED") != "true":
            raise BenchmarkError("Performance benchmarking is disabled", 403)
        try:
            synthetic.require_enabled()
        except HTTPException as error:
            raise BenchmarkError(str(error.detail), error.status_code) from error

    def start(
        self,
        *,
        origin: str,
        template_id: str,
        request_topic: str,
        transaction_count: int,
        target_rate_per_second: float,
        publisher_concurrency: int,
        observation_window_seconds: int,
        synthetic_data_confirmed: bool,
        inventory: dict[str, Any],
    ) -> dict[str, Any]:
        self.require_enabled()
        if not synthetic_data_confirmed:
            raise BenchmarkError("Confirm that all benchmark topics contain only permitted synthetic data", 400)
        if not (1 <= transaction_count <= MAX_TRANSACTIONS):
            raise BenchmarkError(f"Transaction count must be between 1 and {MAX_TRANSACTIONS}", 400)
        if not (0 < target_rate_per_second <= MAX_RATE_PER_SECOND):
            raise BenchmarkError(f"Target rate must be greater than 0 and at most {MAX_RATE_PER_SECOND}", 400)
        if not (1 <= publisher_concurrency <= MAX_PUBLISHER_CONCURRENCY):
            raise BenchmarkError(
                f"Publisher concurrency must be between 1 and {MAX_PUBLISHER_CONCURRENCY}", 400,
            )
        if not (1 <= observation_window_seconds <= MAX_OBSERVATION_WINDOW_SECONDS):
            raise BenchmarkError(
                f"Observation window must be between 1 and {MAX_OBSERVATION_WINDOW_SECONDS} seconds", 400,
            )

        with self._lock:
            self._prune()
            if any(experiment.status not in {"completed", "stopped", "failed"} for experiment in self._experiments.values()):
                raise BenchmarkError("Stop or finish the active performance experiment first", 409)
            if len(self._experiments) >= MAX_EXPERIMENTS:
                raise BenchmarkError("Clear a retained experiment before starting another", 409)
            experiment = Experiment(
                experiment_id=uuid4(),
                origin=origin,
                template_id=template_id,
                request_topic=request_topic,
                transaction_count=transaction_count,
                target_rate_per_second=target_rate_per_second,
                publisher_concurrency=publisher_concurrency,
                observation_window_seconds=observation_window_seconds,
                synthetic_data_confirmed=synthetic_data_confirmed,
            )
            self._experiments[experiment.experiment_id] = experiment
            experiment.thread = threading.Thread(
                target=self._run,
                args=(experiment, inventory),
                daemon=True,
                name=f"workbench-benchmark-{experiment.experiment_id.hex[:8]}",
            )
            experiment.thread.start()
            return experiment.summary()

    def _run(self, experiment: Experiment, inventory: dict[str, Any]) -> None:
        observation_started = False
        try:
            prepared = synthetic.prepare_benchmark(
                experiment.origin,
                experiment.template_id,
                experiment.request_topic,
                experiment.transaction_count,
                inventory,
            )
            messages = prepared["messages"]
            output_topics = prepared["output_topics"]
            experiment.output_topics = output_topics
            experiment.output_event_types = prepared["output_event_types"]
            experiment.transactions = [
                Transaction(event_id=message["event_id"], correlation_id=message["correlation_id"])
                for message in messages
            ]
            if experiment.stop_requested.is_set():
                experiment.status = "stopped"
                return

            identifiers = {
                value
                for transaction in experiment.transactions
                for value in (transaction.event_id, transaction.correlation_id)
            }
            topics = [experiment.request_topic, *output_topics]
            started = observer.observation_manager.start(
                topics,
                owner="performance_benchmark",
                identifier_allowlist=identifiers,
                retain_payload=False,
            )
            experiment.observer_session_id = UUID(started["session_id"])
            observation_started = True
            experiment.status = "running"
            publisher = synthetic._new_publisher_client()
            try:
                self._publish(experiment, messages, publisher)
            finally:
                publisher.transport.close()
            experiment.status = "draining"
            experiment.settled_at = _now()
            experiment.status = "observing"
            threading.Event().wait(experiment.observation_window_seconds)
            experiment.observation_ends_at = _now()

            session = observer.observation_manager.stop(
                experiment.observer_session_id,
                owner="performance_benchmark",
            )
            observation_started = False
            captures = observer.observation_manager.messages(
                experiment.observer_session_id,
                limit=observer.MAX_MESSAGES_PER_SESSION,
            )["messages"]
            self._finish_results(experiment, session, captures)
            experiment.status = "stopped" if experiment.stop_requested.is_set() else "completed"
        except HTTPException as error:
            experiment.error = str(error.detail)
            experiment.status = "failed"
            logger.warning("Performance experiment %s failed: %s", experiment.experiment_id, error.detail)
        except (BenchmarkError, observer.ObservationError, OSError, RuntimeError, ValueError) as error:
            experiment.error = str(error)
            experiment.status = "failed"
            logger.exception("Performance experiment %s failed", experiment.experiment_id)
        finally:
            if observation_started and experiment.observer_session_id is not None:
                try:
                    observer.observation_manager.stop(
                        experiment.observer_session_id,
                        owner="performance_benchmark",
                    )
                except observer.ObservationError as error:
                    experiment.error = f"{experiment.error or 'Experiment ended'}; observer cleanup required: {error}"
                    experiment.status = "cleanup_required"
                    logger.exception("Performance experiment observer cleanup failed")

    def _publish(
        self,
        experiment: Experiment,
        messages: list[dict[str, Any]],
        publisher: Any | None = None,
    ) -> None:
        interval = 1 / experiment.target_rate_per_second
        next_due = time.monotonic()
        next_index = 0
        inflight: dict[Future[dict[str, Any]], Transaction] = {}
        with ThreadPoolExecutor(max_workers=experiment.publisher_concurrency) as executor:
            while next_index < len(messages) or inflight:
                now = time.monotonic()
                can_submit = (
                    next_index < len(messages)
                    and not experiment.stop_requested.is_set()
                    and len(inflight) < experiment.publisher_concurrency
                )
                if can_submit and now >= next_due:
                    transaction = experiment.transactions[next_index]
                    transaction.publication_status = "in_flight"
                    transaction.publication_started_at = _now()
                    if experiment.started_at is None:
                        experiment.started_at = transaction.publication_started_at
                    if publisher is None:
                        future = executor.submit(
                            synthetic._publish_prevalidated_message,
                            experiment.request_topic,
                            messages[next_index],
                        )
                    else:
                        future = executor.submit(
                            synthetic._publish_prevalidated_message,
                            experiment.request_topic,
                            messages[next_index],
                            publisher,
                        )
                    inflight[future] = transaction
                    next_index += 1
                    next_due = now + interval
                    continue
                if not inflight:
                    if experiment.stop_requested.is_set() or next_index >= len(messages):
                        break
                    experiment.stop_requested.wait(max(0, next_due - now))
                    continue
                timeout = max(0, next_due - now) if can_submit else None
                done, _ = wait(inflight, timeout=timeout, return_when=FIRST_COMPLETED)
                for future in done:
                    transaction = inflight.pop(future)
                    try:
                        result = future.result()
                    except HTTPException as error:
                        transaction.error = str(error.detail)
                        transaction.publication_status = (
                            "acceptance_unknown" if error.status_code == 504 else "failed"
                        )
                    except (OSError, RuntimeError, ValueError) as error:
                        transaction.error = str(error)
                        transaction.publication_status = "failed"
                        logger.exception("Synthetic benchmark publication failed")
                    else:
                        transaction.publication_status = "broker_accepted"
                        transaction.message_id = result["message_id"]
                        transaction.broker_accepted_at = datetime.fromisoformat(result["broker_accepted_at"])
                        transaction.publish_latency_ms = result["publish_latency_ms"]
                        transaction.trace_id = result.get("trace_id")
    def _finish_results(
        self,
        experiment: Experiment,
        session: dict[str, Any],
        captures: list[dict[str, Any]],
    ) -> None:
        by_event = {transaction.event_id: transaction for transaction in experiment.transactions}
        by_correlation = {transaction.correlation_id: transaction for transaction in experiment.transactions}
        for capture in sorted(captures, key=lambda item: item["observed_at"]):
            event_id = capture.get("event_id")
            correlation_id = capture.get("correlation_id")
            if capture["topic"] == experiment.request_topic:
                transaction = by_event.get(event_id)
                if transaction is not None and correlation_id == transaction.correlation_id:
                    transaction.trace_id = transaction.trace_id or capture.get("trace_id")
                continue
            if capture["topic"] not in experiment.output_topics:
                continue
            transaction = by_correlation.get(correlation_id)
            if (
                transaction is None
                or capture.get("causation_id") != transaction.event_id
                or not capture.get("event_id")
                or capture.get("event_type") not in experiment.output_event_types.get(capture["topic"], [])
            ):
                continue
            if transaction.output_status == "observed":
                transaction.duplicate_outputs += 1
                continue
            transaction.output_status = "observed"
            transaction.output_event_id = event_id
            transaction.output_event_type = capture.get("event_type")
            transaction.output_topic = capture["topic"]
            transaction.output_observed_at = datetime.fromisoformat(capture["observed_at"])
            transaction.trace_id = transaction.trace_id or capture.get("trace_id")
            if transaction.broker_accepted_at is not None:
                latency = (
                    transaction.output_observed_at - transaction.broker_accepted_at
                ).total_seconds() * 1000
                if latency >= 0:
                    transaction.output_latency_ms = latency

        observation_limited = bool(
            session["evicted_count"]
            or session.get("observation_error_count", 0)
            or session.get("unidentifiable_count", 0)
            or session["status"] not in {"stopped", "cleanup_required"}
        )
        for transaction in experiment.transactions:
            if transaction.publication_status == "not_started":
                transaction.output_status = "not_observed"
            elif transaction.publication_status != "broker_accepted" and transaction.output_status != "observed":
                transaction.output_status = "not_applicable"
            elif transaction.output_status != "observed":
                transaction.output_status = "indeterminate" if observation_limited else "incomplete"

        latencies_publish = [
            item.publish_latency_ms for item in experiment.transactions
            if item.publish_latency_ms is not None
        ]
        latencies_output = [
            item.output_latency_ms for item in experiment.transactions
            if item.output_latency_ms is not None
        ]
        accepted = sum(item.publication_status == "broker_accepted" for item in experiment.transactions)
        accepted_completed = sum(
            item.publication_status == "broker_accepted" and item.output_status == "observed"
            for item in experiment.transactions
        )
        attempted = sum(item.publication_status != "not_started" for item in experiment.transactions)
        completed = sum(item.output_status == "observed" for item in experiment.transactions)
        incomplete = sum(item.output_status == "incomplete" for item in experiment.transactions)
        indeterminate = sum(item.output_status == "indeterminate" for item in experiment.transactions)
        failed = sum(item.publication_status == "failed" for item in experiment.transactions)
        unknown = sum(item.publication_status == "acceptance_unknown" for item in experiment.transactions)
        duplicates = sum(item.duplicate_outputs for item in experiment.transactions)
        publication_elapsed = max(
            0.001,
            ((experiment.settled_at or experiment.started_at) - experiment.started_at).total_seconds()
            if experiment.started_at is not None else 0.001,
        )
        completion_elapsed = max(
            0.001,
            ((experiment.observation_ends_at or _now()) - experiment.started_at).total_seconds()
            if experiment.started_at is not None else 0.001,
        )
        trace_ids = {
            item.trace_id for item in experiment.transactions
            if item.trace_id is not None
        }
        experiment.results = {
            "counts": {
                "configured": experiment.transaction_count,
                "attempted": attempted,
                "not_started": experiment.transaction_count - attempted,
                "broker_accepted": accepted,
                "publication_failed": failed,
                "acceptance_unknown": unknown,
                "output_completed": completed,
                "output_incomplete": incomplete,
                "output_indeterminate": indeterminate,
                "duplicate_outputs": duplicates,
            },
            "rates_percent": {
                "broker_acceptance_of_attempts": round(accepted / attempted * 100, 2)
                if attempted else None,
                "observed_completion_of_accepted": round(accepted_completed / accepted * 100, 2)
                if accepted else None,
            },
            "throughput_per_second": {
                "target_publication_rate": experiment.target_rate_per_second,
                "attempted": round(attempted / publication_elapsed, 3),
                "broker_accepted": round(accepted / publication_elapsed, 3),
                "output_completed": round(completed / completion_elapsed, 3),
                "publication_window_seconds": round(publication_elapsed, 3),
                "completion_measurement_window_seconds": round(completion_elapsed, 3),
            },
            "latency": {
                "publication_call_to_broker_acceptance": _duration_percentiles(latencies_publish),
                "broker_acceptance_to_first_observed_output": _duration_percentiles(latencies_output),
            },
            "observation": {
                "status": "limited" if observation_limited else "available",
                "captured_count": session["captured_count"],
                "filtered_count": session.get("filtered_count", 0),
                "unidentifiable_count": session.get("unidentifiable_count", 0),
                "evicted_count": session["evicted_count"],
                "error_count": session.get("observation_error_count", 0),
                "last_error": session["last_error"],
            },
            "service_spans": _service_span_results(trace_ids),
            "transactions": [item.summary() for item in experiment.transactions],
        }

    def get(self, experiment_id: UUID) -> dict[str, Any]:
        with self._lock:
            return self._experiment(experiment_id).summary()

    def list(self) -> dict[str, Any]:
        with self._lock:
            self._prune()
            experiments = sorted(self._experiments.values(), key=lambda item: item.created_at, reverse=True)
            return {"experiments": [item.summary() for item in experiments]}

    def stop(self, experiment_id: UUID) -> dict[str, Any]:
        with self._lock:
            experiment = self._experiment(experiment_id)
            if experiment.status == "cleanup_required" and experiment.observer_session_id is not None:
                try:
                    session = observer.observation_manager.stop(
                        experiment.observer_session_id,
                        owner="performance_benchmark",
                    )
                    captures = observer.observation_manager.messages(
                        experiment.observer_session_id,
                        limit=observer.MAX_MESSAGES_PER_SESSION,
                    )["messages"]
                except observer.ObservationError as error:
                    raise BenchmarkError(str(error), error.status_code) from error
                if experiment.results is None:
                    self._finish_results(experiment, session, captures)
                experiment.status = "stopped" if experiment.stop_requested.is_set() else "completed"
                experiment.error = None
                return experiment.summary()
            if experiment.status in {"completed", "stopped", "failed", "cleanup_required"}:
                return experiment.summary()
            experiment.stop_requested.set()
            return experiment.summary()

    def clear(self, experiment_id: UUID) -> dict[str, str]:
        with self._lock:
            experiment = self._experiment(experiment_id)
            if experiment.status not in {"completed", "stopped", "failed"}:
                raise BenchmarkError("Stop and clean up the experiment before clearing it", 409)
            if experiment.observer_session_id is not None:
                try:
                    observer.observation_manager.clear(
                        experiment.observer_session_id,
                        owner="performance_benchmark",
                    )
                except observer.ObservationError as error:
                    if error.status_code != 404:
                        raise BenchmarkError(str(error), error.status_code) from error
            del self._experiments[experiment_id]
            return {"experiment_id": str(experiment_id), "status": "cleared"}


benchmark_manager = BenchmarkManager()
