import unittest
from unittest.mock import patch, Mock
from pydantic import ValidationError
from stream_agent.analysis import analyze
from stream_agent.config import Settings
from stream_agent.detector import Baseline, evaluate
from stream_agent.models import Event


class EventTests(unittest.TestCase):
    def test_serialization_and_partition_key(self):
        e = Event(source="factory.1", metric="temperature", value=99)
        self.assertEqual(Event.model_validate_json(e.model_dump_json()), e)
        self.assertEqual(e.partition_key, "factory.1:temperature")

    def test_rejects_invalid_values(self):
        for value in (float("nan"), float("inf"), 1e13):
            with self.assertRaises(ValidationError):
                Event(source="factory", metric="temperature", value=value)

    def test_rejects_invalid_identity_and_timestamp(self):
        with self.assertRaises(ValidationError):
            Event(source="x:y", metric="temperature", value=100)
        with self.assertRaises(ValidationError):
            Event(source="x", metric="temperature", value=100, timestamp="2026-01-01T00:00:00")

    def test_rejects_invalid_config(self):
        with self.assertRaises(ValueError):
            Settings(warmup=1)


class AnalystTests(unittest.TestCase):
    def setUp(self):
        self.decision, _ = evaluate(
            Event(source="secret-name", metric="secret-metric", value=150, tags={"secret": "private"}),
            Baseline(20, 100, 19), warmup=20, threshold=4, min_std=0.1)

    def test_offline_analysis(self):
        insight = analyze(self.decision, Settings(ai_base_url="", ai_model=""))
        self.assertEqual(insight.method, "rule_based")
        self.assertEqual(insight.event_id, self.decision.event.event_id)

    @patch("httpx.post")
    def test_optional_llm_and_data_minimization(self, post):
        response = Mock()
        response.json.return_value = {"choices": [{"message": {"content": '{"summary":"Unusual reading","recommendation":"Verify upstream data"}'}}]}
        post.return_value = response
        result = analyze(self.decision, Settings(ai_base_url="http://model.local/v1", ai_model="test", ai_api_key="key"))
        self.assertEqual(result.method, "llm")
        body = str(post.call_args.kwargs["json"])
        self.assertNotIn("secret-name", body)
        self.assertNotIn("secret-metric", body)
        self.assertNotIn("private", body)

    @patch("httpx.post", side_effect=RuntimeError("unavailable"))
    def test_llm_failure_fallback(self, post):
        result = analyze(self.decision, Settings(ai_base_url="http://model.local/v1", ai_model="test"))
        self.assertEqual(result.method, "rule_based")


if __name__ == "__main__":
    unittest.main()
