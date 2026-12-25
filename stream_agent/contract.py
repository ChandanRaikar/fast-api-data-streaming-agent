"""Opt-in live Kafka contract smoke test; assumes default topics and thresholds."""
import argparse
import json
import time
from uuid import uuid4
from confluent_kafka import TopicPartition
from stream_agent.config import settings
from stream_agent.kafka import consumer, Publisher
from stream_agent.models import Event
from stream_agent.store import Store


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--timeout", type=int, default=90)
    args = p.parse_args()
    suffix = uuid4().hex[:12]
    source = "contract-" + suffix
    topics = (settings.result_topic, settings.alert_topic, settings.insight_topic, settings.dlq_topic)
    c = consumer(settings, "contract-" + suffix)
    pub = Publisher(settings)
    store = Store(settings)
    try:
        # Establish offsets before producing test records, then read committed only.
        positions = []
        for topic in topics:
            info = c.list_topics(topic, timeout=10).topics[topic]
            for part in info.partitions:
                tp = TopicPartition(topic, part)
                _, upper = c.get_watermark_offsets(tp, timeout=10)
                positions.append(TopicPartition(topic, part, upper))
        c.assign(positions)
        events = [Event(source=source, metric="latency_ms", value=100 + i%3-1) for i in range(25)]
        events.append(Event(source=source, metric="latency_ms", value=180))
        ids = {str(e.event_id) for e in events}
        spike = events[-1]
        for e in events:
            pub.send(settings.input_topic, e.partition_key, e.model_dump_json())
        pub.send(settings.input_topic, spike.partition_key, spike.model_dump_json())
        bad = "{invalid-json:" + suffix
        pub.send(settings.input_topic, source+":bad", bad)
        import hashlib
        checksum = hashlib.sha256(bad.encode()).hexdigest()
        counts = dict.fromkeys(topics, 0)
        deadline = time.monotonic() + args.timeout
        settle = None
        while time.monotonic() < deadline:
            msg = c.poll(0.5)
            if msg is not None:
                if msg.error():
                    raise RuntimeError("Kafka contract poll error")
                data = json.loads(msg.value())
                if msg.topic() == settings.dlq_topic:
                    if data.get("sha256") == checksum and data.get("reason") == "invalid_event":
                        assert "payload_b64" not in data
                        counts[msg.topic()] += 1
                elif msg.key().decode() in ids:
                    counts[msg.topic()] += 1
            expected = {settings.result_topic: 26, settings.alert_topic: 1,
                        settings.insight_topic: 1, settings.dlq_topic: 1}
            if any(counts[k] > expected[k] for k in counts):
                raise AssertionError(f"Unexpected duplicate output: {counts}")
            if counts == expected:
                if settle is None:
                    settle = time.monotonic() + 3
                if time.monotonic() >= settle:
                    d = store.client.get(store.key("decision:"+str(spike.event_id)))
                    assert d and json.loads(d)["data"]["status"] == "anomaly"
                    print("PASS: transactional outputs, duplicate suppression, Redis anomaly, analyst, DLQ")
                    return
        raise SystemExit(f"Contract timed out: {counts}")
    finally:
        c.close()
        store.client.close()


if __name__ == "__main__":
    main()
