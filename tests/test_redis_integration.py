"""Opt in with RUN_REDIS_TESTS=1 and a local/test Redis instance."""
import os
import unittest
from uuid import uuid4


@unittest.skipUnless(os.getenv("RUN_REDIS_TESTS") == "1", "Requires running Redis")
class StoreTests(unittest.TestCase):
    def setUp(self):
        from stream_agent.store import Store
        from stream_agent.config import Settings
        self.store = Store(Settings(prefix="test-stream-agent:" + str(uuid4()), warmup=3))

    def tearDown(self):
        client = self.store.client
        for key in client.scan_iter(match=self.store.cfg.prefix + ":*"):
            client.delete(key)
        client.close()

    def test_idempotent_decision_and_insight(self):
        from stream_agent.models import Event
        from stream_agent.analysis import rule_based
        for value in (99, 100, 101):
            self.store.process(Event(source="test", metric="metric", value=value))
        e = Event(source="test", metric="metric", value=150)
        d = self.store.process(e)
        self.assertEqual(d.status, "anomaly")
        self.assertEqual(self.store.process(e), d)
        self.assertEqual(self.store.counts()["processed"], 4)
        with self.assertRaises(ValueError):
            self.store.process(e.model_copy(update={"value": 155}))
        result = self.store.save_insight(rule_based(d))
        self.assertEqual(self.store.save_insight(rule_based(d)), result)
        self.assertEqual(self.store.counts()["insights"], 1)
        self.assertEqual(len(self.store.latest()), 5)

    def test_distinct_duplicate_and_replay(self):
        from stream_agent.models import Event
        e = Event(source="test", metric="metric", value=10)
        first = self.store.process_record(e, "stream.events:0:1")
        replay = self.store.process_record(e, "stream.events:0:1")
        duplicate = self.store.process_record(e, "stream.events:0:2")
        self.assertTrue(first.emit)
        self.assertTrue(replay.emit)
        self.assertFalse(duplicate.emit)
        self.assertEqual(first.decision, replay.decision)
        self.assertEqual(self.store.counts()["processed"], 1)
