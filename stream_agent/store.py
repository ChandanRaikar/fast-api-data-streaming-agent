"""Atomic Redis decisions, provenance, cardinality guard and bounded activity."""
import json
from dataclasses import asdict
from redis import Redis
from redis.exceptions import WatchError
from stream_agent.config import Settings
from stream_agent.detector import Baseline, evaluate
from stream_agent.models import Event, Decision, Insight
from stream_agent.delivery import StoredDecision, envelope, decode_envelope, EventConflict, CapacityExceeded


def redis_options(cfg, async_client=False):
    opts = {"decode_responses": True, "socket_connect_timeout": 3, "socket_timeout": 10 if async_client else 8,
            "health_check_interval": 30, "max_connections": cfg.max_sse + 10 if async_client else 128}
    if cfg.redis_url.startswith("rediss://"):
        opts["ssl_cert_reqs"] = "required"
        opts["ssl_check_hostname"] = True
        if cfg.redis_ca:
            opts["ssl_ca_certs"] = cfg.redis_ca
    return opts


class Store:
    def __init__(self, cfg: Settings, client=None):
        self.cfg = cfg
        self.client = client if client is not None else Redis.from_url(cfg.redis_url, **redis_options(cfg))

    def key(self, suffix):
        return f"{self.cfg.prefix}:{suffix}"

    @property
    def stream(self):
        return self.key("activity")

    def process(self, event: Event) -> Decision:
        return self.process_record(event, None).decision

    def process_record(self, event, origin):
        dedup = self.key(f"decision:{event.event_id}")
        baseline = self.key(f"baseline:{event.partition_key}")
        registry = self.key("baselines")
        for _ in range(20):
            try:
                with self.client.pipeline() as pipe:
                    pipe.watch(dedup, baseline)
                    prior = pipe.get(dedup)
                    if prior:
                        result = decode_envelope(prior, Decision, origin)
                        if result.decision.event != event:
                            raise EventConflict("event_id already used with different payload")
                        return result
                    raw = pipe.get(baseline)
                    if raw is None:
                        pipe.watch(registry)
                        known = pipe.sismember(registry, event.partition_key)
                        if not known and pipe.scard(registry) >= self.cfg.max_baselines:
                            raise CapacityExceeded("baseline cardinality limit reached")
                    stats = Baseline(**json.loads(raw)) if raw else Baseline()
                    decision, updated = evaluate(event, stats, warmup=self.cfg.warmup,
                                                 threshold=self.cfg.threshold, min_std=self.cfg.min_std)
                    payload = decision.model_dump_json()
                    pipe.multi()
                    if raw is None:
                        pipe.sadd(registry, event.partition_key)
                    pipe.set(baseline, json.dumps(asdict(updated)))
                    pipe.set(dedup, envelope(decision, origin), ex=self.cfg.dedup_seconds)
                    pipe.hincrby(self.key("counts"), "processed", 1)
                    pipe.hincrby(self.key("counts"), decision.status, 1)
                    pipe.xadd(self.stream, {"type": "decision", "data": payload},
                              maxlen=self.cfg.stream_limit, approximate=True)
                    pipe.execute()
                    return StoredDecision(decision, True)
            except WatchError:
                continue
        raise RuntimeError("Redis transaction contention")

    def get_insight(self, event_id, origin=None):
        raw = self.client.get(self.key(f"insight:{event_id}"))
        return decode_envelope(raw, Insight, origin) if raw else None

    def save_insight(self, insight: Insight) -> Insight:
        return self.save_insight_record(insight, None).decision

    def save_insight_record(self, insight, origin):
        key = self.key(f"insight:{insight.event_id}")
        for _ in range(20):
            try:
                with self.client.pipeline() as pipe:
                    pipe.watch(key)
                    prior = pipe.get(key)
                    if prior:
                        return decode_envelope(prior, Insight, origin)
                    payload = insight.model_dump_json()
                    pipe.multi()
                    pipe.set(key, envelope(insight, origin), ex=self.cfg.dedup_seconds)
                    pipe.hincrby(self.key("counts"), "insights", 1)
                    pipe.xadd(self.stream, {"type": "insight", "data": payload},
                              maxlen=self.cfg.stream_limit, approximate=True)
                    pipe.execute()
                    return StoredDecision(insight, True)
            except WatchError:
                continue
        raise RuntimeError("Redis transaction contention")

    def allow_request(self, scope, limit):
        script = """
        local count = redis.call('INCR', KEYS[1])
        if count == 1 then redis.call('EXPIRE', KEYS[1], 60) end
        return {count, redis.call('TTL', KEYS[1])}
        """
        count, ttl = self.client.eval(script, 1, self.key("ratelimit:" + scope))
        return int(count) <= limit, max(int(ttl), 1)

    def counts(self):
        counts = self.client.hgetall(self.key("counts"))
        return {name: int(counts.get(name, 0)) for name in
                ("processed", "warming_up", "normal", "anomaly", "insights")}

    def latest(self, limit=50):
        items = self.client.xrevrange(self.stream, count=limit)
        return [{"id": i, "type": row["type"], "data": json.loads(row["data"])} for i, row in items]
