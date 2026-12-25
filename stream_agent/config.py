"""Fail-closed production configuration; no embedded production credentials."""
from dataclasses import dataclass, field
from math import isfinite
import os
from pathlib import Path
from urllib.parse import urlsplit


def env(name, default=""):
    path = os.getenv(name + "_FILE")
    if path:
        if os.getenv(name):
            raise ValueError(f"Set either {name} or {name}_FILE, not both")
        return Path(path).read_text().strip()
    return os.getenv(name, default)


def integer(name, default):
    return int(env(name, str(default)))


def decimal(name, default):
    return float(env(name, str(default)))


@dataclass(frozen=True)
class Settings:
    mode: str = field(default_factory=lambda: env("APP_ENV", "development"))
    role: str = field(default_factory=lambda: env("APP_ROLE", "api"))
    kafka_servers: str = field(default_factory=lambda: env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"))
    kafka_protocol: str = field(default_factory=lambda: env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"))
    kafka_mechanism: str = field(default_factory=lambda: env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"))
    kafka_username: str = field(default_factory=lambda: env("KAFKA_SASL_USERNAME", ""), repr=False)
    kafka_password: str = field(default_factory=lambda: env("KAFKA_SASL_PASSWORD", ""), repr=False)
    kafka_ca: str = field(default_factory=lambda: env("KAFKA_SSL_CA_LOCATION", ""))
    kafka_cert: str = field(default_factory=lambda: env("KAFKA_SSL_CERTIFICATE_LOCATION", ""))
    kafka_key: str = field(default_factory=lambda: env("KAFKA_SSL_KEY_LOCATION", ""))
    redis_url: str = field(default_factory=lambda: env("REDIS_URL", "redis://localhost:6379/0"), repr=False)
    redis_ca: str = field(default_factory=lambda: env("REDIS_SSL_CA_CERTS", ""))
    input_topic: str = field(default_factory=lambda: env("INPUT_TOPIC", "stream.events"))
    result_topic: str = field(default_factory=lambda: env("RESULT_TOPIC", "stream.decisions"))
    alert_topic: str = field(default_factory=lambda: env("ALERT_TOPIC", "stream.alerts"))
    insight_topic: str = field(default_factory=lambda: env("INSIGHT_TOPIC", "stream.insights"))
    dlq_topic: str = field(default_factory=lambda: env("DLQ_TOPIC", "stream.dlq"))
    detector_group: str = field(default_factory=lambda: env("DETECTOR_GROUP", "stream-detector-v1"))
    analyst_group: str = field(default_factory=lambda: env("ANALYST_GROUP", "stream-analyst-v1"))
    prefix: str = field(default_factory=lambda: env("REDIS_PREFIX", "stream-agent-v1"))
    dedup_seconds: int = field(default_factory=lambda: integer("DEDUP_SECONDS", 604800))
    stream_limit: int = field(default_factory=lambda: integer("STREAM_LIMIT", 10000))
    max_baselines: int = field(default_factory=lambda: integer("MAX_BASELINES", 100000))
    warmup: int = field(default_factory=lambda: integer("WARMUP_SAMPLES", 20))
    threshold: float = field(default_factory=lambda: decimal("Z_THRESHOLD", 4))
    min_std: float = field(default_factory=lambda: decimal("MIN_STD", 0.1))
    ai_base_url: str = field(default_factory=lambda: env("AI_BASE_URL"))
    ai_model: str = field(default_factory=lambda: env("AI_MODEL"))
    ai_api_key: str = field(default_factory=lambda: env("AI_API_KEY"), repr=False)
    ai_timeout: float = field(default_factory=lambda: decimal("AI_TIMEOUT_SECONDS", 12))
    api_key: str = field(default_factory=lambda: env("STREAM_API_KEY"), repr=False)
    ingest_key: str = field(default_factory=lambda: env("STREAM_INGEST_KEY"), repr=False)
    read_key: str = field(default_factory=lambda: env("STREAM_READ_KEY"), repr=False)
    ingest_rpm: int = field(default_factory=lambda: integer("INGEST_REQUESTS_PER_MINUTE", 6000))
    read_rpm: int = field(default_factory=lambda: integer("READ_REQUESTS_PER_MINUTE", 3000))
    max_input_bytes: int = field(default_factory=lambda: integer("MAX_INPUT_BYTES", 32768))
    max_sse: int = field(default_factory=lambda: integer("MAX_SSE_CONNECTIONS", 100))
    metrics_port: int = field(default_factory=lambda: integer("METRICS_PORT", 9100))
    tx_timeout_ms: int = field(default_factory=lambda: integer("KAFKA_TRANSACTION_TIMEOUT_MS", 60000))
    batch_size: int = field(default_factory=lambda: integer("KAFKA_BATCH_SIZE", 50))

    @property
    def production(self):
        return self.mode == "production"

    def __post_init__(self):
        if self.role not in {"api", "detector", "analyst"}:
            raise ValueError("Invalid APP_ROLE")
        if self.mode not in {"development", "production"}:
            raise ValueError("Invalid APP_ENV")
        if self.warmup < 2 or not all(isfinite(v) and v > 0 for v in (self.threshold, self.min_std, self.ai_timeout)):
            raise ValueError("Invalid detector thresholds or timeout")
        if self.ai_timeout > 30 or not 1 <= self.batch_size <= 100:
            raise ValueError("AI timeout >30s or batch size outside supported bounds")
        if min(self.dedup_seconds, self.stream_limit, self.max_baselines, self.ingest_rpm, self.read_rpm, self.max_input_bytes, self.max_sse) < 1:
            raise ValueError("Invalid limits")
        if not 1 <= self.metrics_port <= 65535 or not 30000 <= self.tx_timeout_ms <= 120000:
            raise ValueError("Invalid metrics port or Kafka transaction timeout")
        if len({self.input_topic, self.result_topic, self.alert_topic, self.insight_topic, self.dlq_topic}) != 5:
            raise ValueError("Kafka topics must be distinct")
        if self.kafka_protocol not in {"PLAINTEXT", "SSL", "SASL_SSL"}:
            raise ValueError("Unsupported Kafka security protocol")
        if self.kafka_protocol == "SASL_SSL" and not (self.kafka_username and self.kafka_password):
            raise ValueError("Kafka SASL credentials required")
        if bool(self.ai_base_url) != bool(self.ai_model):
            raise ValueError("Configure both AI_BASE_URL and AI_MODEL or neither")
        if self.ai_base_url and urlsplit(self.ai_base_url).scheme not in {"http", "https"}:
            raise ValueError("Invalid model URL")
        if self.production:
            if self.kafka_protocol not in {"SSL", "SASL_SSL"}:
                raise ValueError("Production requires Kafka TLS")
            if self.kafka_protocol == "SSL" and not (self.kafka_cert and self.kafka_key):
                raise ValueError("Production Kafka SSL requires client certificates")
            redis = urlsplit(self.redis_url)
            if redis.scheme != "rediss" or not redis.password or not redis.hostname:
                raise ValueError("Production requires authenticated rediss:// Redis")
            # Refuse URL overrides that disable TLS verification.
            if redis.query:
                raise ValueError("Production Redis URL query options are forbidden")
            if self.role == "api" and (self.api_key or len(self.ingest_key) < 32 or len(self.read_key) < 32 or self.ingest_key == self.read_key):
                raise ValueError("Production requires distinct ingest/read secrets of at least 32 characters")
            if self.ai_base_url and urlsplit(self.ai_base_url).scheme != "https":
                raise ValueError("Production AI endpoint must use HTTPS")


settings = Settings()
