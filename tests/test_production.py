import unittest
from unittest.mock import Mock, patch
from fastapi import FastAPI
from fastapi.testclient import TestClient
from stream_agent.config import Settings
from stream_agent.delivery import envelope, decode_envelope, record_id
from stream_agent.models import Event
from stream_agent.detector import Baseline, evaluate
from stream_agent.models import Decision
from stream_agent.security import BoundedBody, key_allowed


def prod(**overrides):
    params = dict(mode="production", role="api", kafka_protocol="SASL_SSL", kafka_username="test",
                  kafka_password="fixture", redis_url="rediss://user:fixture@redis:6380/0",
                  ingest_key="a"*40, read_key="b"*40, api_key="", ai_base_url="", ai_model="")
    params.update(overrides)
    return Settings(**params)


class ProductionConfigTests(unittest.TestCase):
    def test_prod_requires_encryption_and_distinct_secret(self):
        for kwargs in (
            {"kafka_protocol": "PLAINTEXT"},
            {"redis_url": "redis://user:fixture@redis:6379/0"},
            {"redis_url": "rediss://user:fixture@redis:6380/0?ssl_cert_reqs=none"},
            {"read_key": "a"*40},
            {"ingest_key": "short"},
            {"ai_base_url": "http://model", "ai_model": "m"},
            {"kafka_password": ""},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                prod(**kwargs)

    def test_scoped_access(self):
        cfg = prod()
        self.assertTrue(key_allowed(cfg, "ingest", "a"*40))
        self.assertTrue(key_allowed(cfg, "read", "b"*40))
        self.assertFalse(key_allowed(cfg, "ingest", "b"*40))
        self.assertFalse(key_allowed(cfg, "read", ""))
        self.assertFalse(key_allowed(cfg, "read", "a"*1000))

    def test_worker_does_not_require_http_keys(self):
        self.assertTrue(prod(role="detector", ingest_key="", read_key="").production)


class ReplayTests(unittest.TestCase):
    def test_replay_vs_separate_duplicate(self):
        event = Event(source="test", metric="value", value=1)
        d, _ = evaluate(event, Baseline(), warmup=20, threshold=4, min_std=.1)
        cached = envelope(d, "stream.events:0:9")
        same = decode_envelope(cached, Decision, "stream.events:0:9")
        separate = decode_envelope(cached, Decision, "stream.events:0:10")
        self.assertTrue(same.emit)
        self.assertFalse(separate.emit)
        self.assertEqual(same.decision, d)
        self.assertEqual(separate.decision, d)

    def test_legacy_state_fails_closed(self):
        with self.assertRaises(RuntimeError):
            decode_envelope('{"event":{}}', Decision, "stream.events:0:0")

    def test_offset_identity(self):
        msg=Mock()
        msg.topic.return_value="events"
        msg.partition.return_value=2
        msg.offset.return_value=9
        self.assertEqual(record_id(msg), "events:2:9")


class BodyLimitTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI()

        @app.post("/")
        async def echo(body: dict):
            return body

        app.add_middleware(BoundedBody, max_bytes=40)
        self.client = TestClient(app)

    def test_small_body(self):
        self.assertEqual(self.client.post("/", json={"ok": 1}).json(), {"ok":1})

    def test_content_length_limit(self):
        response = self.client.post("/", json={"huge": "x"*100})
        self.assertEqual(response.status_code, 413)

    def test_streamed_body_limit(self):
        response = self.client.post("/", content=iter([b'{"a":"', b"x"*100, b'"}']), headers={"content-type":"application/json"})
        self.assertEqual(response.status_code, 413)

    def test_encoding_rejection(self):
        self.assertEqual(self.client.post("/", content=b"test", headers={"Content-Encoding":"gzip"}).status_code, 415)
