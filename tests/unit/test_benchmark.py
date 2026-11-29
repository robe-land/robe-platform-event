from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.error import URLError
from uuid import uuid4

import pytest

from robe_event_platform.workbench import benchmark


def _experiment(transaction_count: int = 4) -> benchmark.Experiment:
    return benchmark.Experiment(
        experiment_id=uuid4(),
        origin="http://email-gmail:8000",
        template_id="retrieval-request",
        request_topic="projects/robe-local/topics/requests",
        transaction_count=transaction_count,
        target_rate_per_second=1,
        publisher_concurrency=1,
        observation_window_seconds=10,
        synthetic_data_confirmed=True,
    )


def test_duration_percentiles_report_samples_without_zero_filling() -> None:
    assert benchmark._duration_percentiles([]) == {
        "sample_count": 0, "p50_ms": None, "p90_ms": None, "p95_ms": None,
    }
    assert benchmark._duration_percentiles([1, 2, 3, 4]) == {
        "sample_count": 4, "p50_ms": 2.5, "p90_ms": 3.7, "p95_ms": 3.85,
    }


def test_results_separate_acceptance_completion_and_incomplete_transactions(monkeypatch) -> None:
    now = datetime.now(timezone.utc)
    experiment = _experiment()
    experiment.started_at = now
    experiment.settled_at = now + timedelta(seconds=1)
    experiment.observation_ends_at = now + timedelta(seconds=3)
    experiment.output_topics = ["projects/robe-local/topics/results"]
    experiment.output_event_types = {experiment.output_topics[0]: ["sample.completed"]}
    first, second, failed, unstarted = [
        benchmark.Transaction(str(uuid4()), f"correlation-{index}")
        for index in range(4)
    ]
    first.publication_status = second.publication_status = "broker_accepted"
    first.broker_accepted_at = second.broker_accepted_at = now
    first.publish_latency_ms = 4
    second.publish_latency_ms = 8
    failed.publication_status = "failed"
    experiment.transactions = [first, second, failed, unstarted]
    monkeypatch.setattr(
        benchmark, "_service_span_results",
        lambda trace_ids: {"status": "missing_trace_context", "trace_count": len(trace_ids), "spans": {}},
    )

    output = {
        "topic": "projects/robe-local/topics/results",
        "event_id": "output-event",
        "event_type": "sample.completed",
        "correlation_id": first.correlation_id,
        "causation_id": first.event_id,
        "observed_at": (now + timedelta(milliseconds=100)).isoformat(),
        "trace_id": None,
    }
    duplicate = {
        **output,
        "event_id": "duplicate-output",
        "observed_at": (now + timedelta(milliseconds=200)).isoformat(),
    }
    session = {
        "status": "stopped",
        "captured_count": 2,
        "filtered_count": 1,
        "evicted_count": 0,
        "observation_error_count": 0,
        "last_error": None,
    }

    unrelated = {**output, "event_id": "unrelated", "event_type": "sample.failed"}
    benchmark.BenchmarkManager()._finish_results(experiment, session, [duplicate, unrelated, output])

    assert experiment.results is not None
    assert experiment.results["counts"] == {
        "configured": 4,
        "attempted": 3,
        "not_started": 1,
        "broker_accepted": 2,
        "publication_failed": 1,
        "acceptance_unknown": 0,
        "output_completed": 1,
        "output_incomplete": 1,
        "output_indeterminate": 0,
        "duplicate_outputs": 1,
    }
    assert experiment.results["latency"]["publication_call_to_broker_acceptance"]["sample_count"] == 2
    assert experiment.results["latency"]["broker_acceptance_to_first_observed_output"]["sample_count"] == 1
    assert first.output_status == "observed"
    assert first.output_event_id == "output-event"
    assert first.output_latency_ms == 100
    assert first.summary()["duplicate_outputs"] == 1
    assert second.summary()["duplicate_outputs"] == 0
    assert second.output_status == "incomplete"
    assert failed.output_status == "not_applicable"
    assert unstarted.output_status == "not_observed"


def test_single_output_is_not_a_duplicate(monkeypatch) -> None:
    now = datetime.now(timezone.utc)
    experiment = _experiment(1)
    experiment.started_at = experiment.settled_at = experiment.observation_ends_at = now
    experiment.output_topics = ["projects/robe-local/topics/results"]
    experiment.output_event_types = {experiment.output_topics[0]: ["sample.completed"]}
    transaction = benchmark.Transaction(str(uuid4()), "correlation")
    transaction.publication_status = "broker_accepted"
    transaction.broker_accepted_at = now
    experiment.transactions = [transaction]
    monkeypatch.setattr(benchmark, "_service_span_results", lambda _: {})

    benchmark.BenchmarkManager()._finish_results(
        experiment,
        {"status": "stopped", "captured_count": 1, "evicted_count": 0, "last_error": None},
        [{
            "topic": experiment.output_topics[0],
            "event_id": "output",
            "event_type": "sample.completed",
            "correlation_id": transaction.correlation_id,
            "causation_id": transaction.event_id,
            "observed_at": now.isoformat(),
        }],
    )

    assert experiment.results["counts"]["duplicate_outputs"] == 0
    assert experiment.results["transactions"][0]["duplicate_outputs"] == 0


def test_missing_output_is_indeterminate_when_observation_was_limited(monkeypatch) -> None:
    now = datetime.now(timezone.utc)
    experiment = _experiment(1)
    experiment.started_at = now
    experiment.observation_ends_at = now + timedelta(seconds=2)
    transaction = benchmark.Transaction(str(uuid4()), "correlation")
    transaction.publication_status = "broker_accepted"
    transaction.broker_accepted_at = now
    experiment.transactions = [transaction]
    monkeypatch.setattr(
        benchmark, "_service_span_results",
        lambda trace_ids: {"status": "missing_trace_context", "trace_count": 0, "spans": {}},
    )

    benchmark.BenchmarkManager()._finish_results(
        experiment,
        {
            "status": "stopped",
            "captured_count": 0,
            "filtered_count": 0,
            "evicted_count": 1,
            "observation_error_count": 0,
            "last_error": None,
        },
        [],
    )

    assert transaction.output_status == "indeterminate"
    assert experiment.results["counts"]["output_incomplete"] == 0
    assert experiment.results["counts"]["output_indeterminate"] == 1


def test_observed_output_is_preserved_when_broker_acceptance_is_unknown(monkeypatch) -> None:
    now = datetime.now(timezone.utc)
    experiment = _experiment(1)
    experiment.started_at = experiment.settled_at = experiment.observation_ends_at = now
    experiment.output_topics = ["projects/robe-local/topics/results"]
    experiment.output_event_types = {experiment.output_topics[0]: ["sample.completed"]}
    transaction = benchmark.Transaction(str(uuid4()), "correlation")
    transaction.publication_status = "acceptance_unknown"
    experiment.transactions = [transaction]
    monkeypatch.setattr(benchmark, "_service_span_results", lambda _: {})

    benchmark.BenchmarkManager()._finish_results(
        experiment,
        {"status": "stopped", "captured_count": 1, "evicted_count": 0, "last_error": None},
        [{
            "topic": experiment.output_topics[0],
            "event_id": "output",
            "event_type": "sample.completed",
            "correlation_id": transaction.correlation_id,
            "causation_id": transaction.event_id,
            "observed_at": now.isoformat(),
        }],
    )

    assert experiment.results["counts"]["acceptance_unknown"] == 1
    assert experiment.results["counts"]["output_completed"] == 1
    assert transaction.output_status == "observed"
    assert transaction.output_latency_ms is None


@pytest.mark.parametrize("concurrency", [2, 4])
def test_publisher_scheduler_respects_target_rate_and_concurrency(monkeypatch, concurrency) -> None:
    experiment = _experiment(concurrency + 1)
    experiment.target_rate_per_second = 10
    experiment.publisher_concurrency = concurrency
    experiment.transactions = [
        benchmark.Transaction(str(uuid4()), f"correlation-{index}")
        for index in range(experiment.transaction_count)
    ]
    messages = [
        {"event_id": transaction.event_id, "correlation_id": transaction.correlation_id}
        for transaction in experiment.transactions
    ]
    lock = threading.Lock()
    active = 0
    maximum_active = 0
    starts: list[float] = []

    def publish(_topic, message):
        nonlocal active, maximum_active
        with lock:
            active += 1
            maximum_active = max(maximum_active, active)
            starts.append(time.monotonic())
        time.sleep(0.42)
        with lock:
            active -= 1
        return {
            "message_id": message["event_id"],
            "broker_accepted_at": datetime.now(timezone.utc).isoformat(),
            "publish_latency_ms": 420,
        }

    monkeypatch.setattr(benchmark.synthetic, "_publish_prevalidated_message", publish)
    benchmark.BenchmarkManager()._publish(experiment, messages)

    assert maximum_active == concurrency
    assert len(starts) == experiment.transaction_count
    assert all(right - left >= 0.09 for left, right in zip(starts, starts[1:]))
    assert all(item.publication_status == "broker_accepted" for item in experiment.transactions)


def test_stop_interrupts_wait_until_next_scheduled_publication(monkeypatch) -> None:
    experiment = _experiment(2)
    experiment.target_rate_per_second = 0.5

    class TrackedStopEvent(threading.Event):
        def __init__(self) -> None:
            super().__init__()
            self.waiting = threading.Event()

        def wait(self, timeout=None):
            self.waiting.set()
            return super().wait(timeout)

    stop_event = TrackedStopEvent()
    experiment.stop_requested = stop_event
    experiment.transactions = [
        benchmark.Transaction(str(uuid4()), f"correlation-{index}")
        for index in range(2)
    ]
    first_published = threading.Event()

    def publish(_topic, message):
        first_published.set()
        return {
            "message_id": message["event_id"],
            "broker_accepted_at": datetime.now(timezone.utc).isoformat(),
            "publish_latency_ms": 1,
        }

    monkeypatch.setattr(benchmark.synthetic, "_publish_prevalidated_message", publish)
    messages = [{"event_id": transaction.event_id} for transaction in experiment.transactions]
    worker = threading.Thread(
        target=benchmark.BenchmarkManager()._publish,
        args=(experiment, messages),
        daemon=True,
    )
    worker.start()
    assert first_published.wait(2)
    assert stop_event.waiting.wait(2)
    stop_event.set()
    worker.join(2)

    assert not worker.is_alive()
    assert [item.publication_status for item in experiment.transactions] == [
        "broker_accepted", "not_started",
    ]


def test_unavailable_jaeger_reports_missing_spans(monkeypatch) -> None:
    class UnavailableOpener:
        def open(self, *_args, **_kwargs):
            raise URLError("Jaeger unavailable")

    monkeypatch.setattr(benchmark, "build_opener", lambda *_: UnavailableOpener())

    result = benchmark._service_span_results({"a" * 32, "b" * 32})

    assert result["status"] == "unavailable"
    assert result["trace_count"] == 2
    assert result["unavailable_trace_count"] == 2
    assert result["found_trace_count"] == 0
    assert result["spans"] == {}
