"""Transactional Kafka workers: batch detector, isolated one-record analyst."""
import argparse
import hashlib
import json
import logging
import os
import signal
import socket
import time
from pydantic import ValidationError
from stream_agent.analysis import analyze
from stream_agent.config import settings
from stream_agent.kafka import consumer, TransactionalPublisher
from stream_agent.delivery import record_id, EventConflict, CapacityExceeded
from stream_agent.models import Event, Decision
from stream_agent.store import Store
from stream_agent.monitor import Monitor

log = logging.getLogger(__name__)


def dead_letter(msg, reason):
    identity = record_id(msg)
    payload = msg.value() or b""
    # Do not copy sensitive/invalid inputs into the DLQ; retain replay pointers.
    return (settings.dlq_topic, identity, json.dumps({"id": identity,
        "source_topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
        "reason": reason, "payload_bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}))


def handle_detector(msg, store):
    raw = msg.value() or b""
    if len(raw) > settings.max_input_bytes:
        return [dead_letter(msg, "payload_too_large")], "dlq"
    try:
        data = json.loads(raw)
        if not isinstance(data, dict) or "event_id" not in data or "timestamp" not in data:
            raise ValueError("missing record identity")
        event = Event.model_validate(data)
        if msg.key() != event.partition_key.encode():
            raise ValueError("incorrect partition key")
    except (ValidationError, ValueError, UnicodeDecodeError, RecursionError):
        return [dead_letter(msg, "invalid_event")], "dlq"
    try:
        result = store.process_record(event, record_id(msg))
    except EventConflict:
        return [dead_letter(msg, "event_id_conflict")], "dlq"
    except CapacityExceeded:
        return [dead_letter(msg, "baseline_capacity_exceeded")], "dlq"
    # Corrupted state or Redis failures are NOT poison records. Exit uncommitted.
    if not result.emit:
        return [], "duplicate"
    decision = result.decision
    outputs = [(settings.result_topic, str(event.event_id), decision.model_dump_json())]
    if decision.status == "anomaly":
        outputs.append((settings.alert_topic, str(event.event_id), decision.model_dump_json()))
    return outputs, decision.status


def handle_analyst(msg, store):
    try:
        decision = Decision.model_validate_json(msg.value() or b"")
        if decision.status != "anomaly" or decision.severity not in {"warning", "critical"}:
            raise ValueError("invalid anomaly")
    except (ValidationError, ValueError):
        return [dead_letter(msg, "invalid_anomaly")], "dlq"
    origin = record_id(msg)
    result = store.get_insight(decision.event.event_id, origin)
    if result is None:
        result = store.save_insight_record(analyze(decision, settings), origin)
    if not result.emit:
        return [], "duplicate"
    insight = result.decision
    return [(settings.insight_topic, str(insight.event_id), insight.model_dump_json())], insight.method


def run(role):
    topic, group, handler = (
        (settings.input_topic, settings.detector_group, handle_detector) if role == "detector"
        else (settings.alert_topic, settings.analyst_group, handle_analyst)
    )
    if settings.production and settings.role != role:
        raise ValueError("APP_ROLE must match worker role")
    monitor = Monitor()
    server = monitor.serve(settings.metrics_port)
    c = None
    store = None
    running = True

    def stop(*_):
        nonlocal running
        running = False
        monitor.ready(False)

    def assigned(_, partitions):
        monitor.ready(True)

    def revoked(_, partitions):
        monitor.ready(False)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        c, store = consumer(settings, group), Store(settings)
        store.client.ping()
        # Stable StatefulSet Pod name in production; unique Docker hostname locally.
        instance = os.getenv("INSTANCE_ID", socket.gethostname())
        pub = TransactionalPublisher(settings, f"{settings.prefix}-{role}-{instance}")
        c.subscribe([topic], on_assign=assigned, on_revoke=revoked, on_lost=revoked)
        log.info("worker_start role=%s topic=%s group=%s", role, topic, group)
        while running:
            monitor.tick()
            records = c.consume(num_messages=settings.batch_size if role == "detector" else 1, timeout=1)
            batch = []
            for msg in records:
                if msg.error():
                    monitor.inc("kafka_poll_errors_total")
                    monitor.ready(False)
                    if msg.error().fatal():
                        raise RuntimeError("Fatal Kafka poll error")
                else:
                    batch.append(msg)
            if not batch:
                # Empty poll is normal. Assignment alone controls readiness.
                if c.assignment() and not records:
                    monitor.ready(True)
                continue
            outputs, outcomes = [], []
            start = time.monotonic()
            for msg in batch:
                records_out, outcome = handler(msg, store)
                outputs.extend(records_out)
                outcomes.append(outcome)
                monitor.tick()
            pub.commit_batch(batch, outputs, c)
            monitor.ready(True)
            monitor.tick()
            monitor.inc("input_records_total", len(batch))
            monitor.inc("output_records_total", len(outputs))
            for outcome in outcomes:
                monitor.inc(f"{outcome}_total")
            monitor.observe("batch_duration_seconds", time.monotonic() - start)
    except Exception:
        monitor.inc("worker_failures_total")
        # Do not log exception payloads, URLs, credentials or invalid input.
        log.error("worker_failure role=%s; exiting for supervisor restart", role)
        raise
    finally:
        monitor.ready(False)
        if c:
            c.close()
        if store:
            store.client.close()
        server.shutdown()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=["detector", "analyst"])
    try:
        run(parser.parse_args().role)
    except Exception as exc:
        # Avoid printing third-party exception details which may contain connection info.
        log.error("worker_exit type=%s", type(exc).__name__)
        raise SystemExit(1) from None
