"""Kafka transaction boundary: output records + source offsets commit together."""
from threading import Lock
from confluent_kafka import Producer, Consumer, TopicPartition
from stream_agent.config import Settings


def connection_config(cfg: Settings):
    conf = {"bootstrap.servers": cfg.kafka_servers, "security.protocol": cfg.kafka_protocol}
    if cfg.kafka_protocol != "PLAINTEXT":
        conf.update({"enable.ssl.certificate.verification": True, "ssl.endpoint.identification.algorithm": "https"})
        for key, value in (("ssl.ca.location", cfg.kafka_ca), ("ssl.certificate.location", cfg.kafka_cert), ("ssl.key.location", cfg.kafka_key)):
            if value:
                conf[key] = value
    if cfg.kafka_protocol == "SASL_SSL":
        conf.update({"sasl.mechanism": cfg.kafka_mechanism, "sasl.username": cfg.kafka_username, "sasl.password": cfg.kafka_password})
    return conf


def producer_config(cfg):
    return {**connection_config(cfg), "enable.idempotence": True, "acks": "all",
            "compression.type": "lz4", "message.timeout.ms": 15000,
            "queue.buffering.max.messages": 10000, "linger.ms": 5}


class Publisher:
    """HTTP ingress acknowledges the Kafka record before returning."""
    def __init__(self, cfg: Settings):
        self.producer = Producer(producer_config(cfg))
        self.lock = Lock()

    def send(self, topic: str, key: str, payload: str):
        errors = []
        with self.lock:
            self.producer.produce(topic, key=key.encode(), value=payload.encode(),
                                  on_delivery=lambda err, msg: errors.append(err) if err else None)
            pending = self.producer.flush(16)
            if pending or errors:
                raise RuntimeError("Kafka delivery not confirmed")


class TransactionalPublisher:
    def __init__(self, cfg, transaction_id):
        self.producer = Producer({**producer_config(cfg), "transactional.id": transaction_id,
                                  "transaction.timeout.ms": cfg.tx_timeout_ms})
        self.producer.init_transactions(60)

    def commit_batch(self, messages, outputs, consumer):
        self.producer.begin_transaction()
        try:
            errors = []
            for topic, key, payload in outputs:
                self.producer.produce(topic, key=key.encode(), value=payload.encode(),
                                      on_delivery=lambda err, msg: errors.append(err) if err else None)
            if self.producer.flush(16) or errors:
                raise RuntimeError("Transactional output delivery failed")
            offsets = {}
            for msg in messages:
                k = (msg.topic(), msg.partition())
                offsets[k] = max(offsets.get(k, 0), msg.offset() + 1)
            self.producer.send_offsets_to_transaction(
                [TopicPartition(t, p, o) for (t, p), o in offsets.items()],
                consumer.consumer_group_metadata(), 16)
            self.producer.commit_transaction(16)
        except Exception:
            # A commit may have succeeded despite a client timeout. Do not retry
            # in-place; restart and let the broker's committed offset decide.
            try:
                self.producer.abort_transaction(16)
            except Exception:
                pass
            raise


def consumer(cfg: Settings, group: str):
    return Consumer({**connection_config(cfg), "group.id": group,
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
        "enable.auto.offset.store": False, "isolation.level": "read_committed",
        "max.poll.interval.ms": 300000, "session.timeout.ms": 45000,
        "partition.assignment.strategy": "range", "max.partition.fetch.bytes": 1048576})
