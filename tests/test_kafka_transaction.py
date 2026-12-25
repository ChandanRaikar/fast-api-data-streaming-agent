"""Verify transaction orchestration with a fake Kafka binding, without a broker."""
import importlib.util
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import Mock, patch
from stream_agent.config import Settings


class KafkaTransactionTests(unittest.TestCase):
    def setUp(self):
        self.producer = Mock()
        self.producer.flush.return_value = 0
        self.binding = types.ModuleType("confluent_kafka")
        self.binding.Producer = Mock(return_value=self.producer)
        self.binding.Consumer = Mock()
        self.binding.TopicPartition = lambda *x: x
        source = Path(__file__).resolve().parents[1]/"stream_agent"/"kafka.py"
        spec = importlib.util.spec_from_file_location("kafka_transaction_test_target", source)
        self.mod = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {"confluent_kafka": self.binding}):
            spec.loader.exec_module(self.mod)
        self.pub = self.mod.TransactionalPublisher(Settings(), "test-transaction")
        self.consumer = Mock()
        self.consumer.consumer_group_metadata.return_value = "group-meta"

    @staticmethod
    def msg(partition, offset):
        m=Mock()
        m.topic.return_value="events"
        m.partition.return_value=partition
        m.offset.return_value=offset
        return m

    def test_offsets_and_output_in_transaction(self):
        self.pub.commit_batch([self.msg(0, 7), self.msg(0, 8), self.msg(1, 2)], [("decisions", "id", "{}")], self.consumer)
        calls = [c[0] for c in self.producer.method_calls]
        self.assertEqual(calls, ["init_transactions","begin_transaction","produce","flush","send_offsets_to_transaction","commit_transaction"])
        self.producer.send_offsets_to_transaction.assert_called_once_with([("events",0,9),("events",1,3)],"group-meta",16)

    def test_failed_delivery_aborts_and_never_commits_offsets(self):
        self.producer.flush.return_value=1
        with self.assertRaises(RuntimeError):
            self.pub.commit_batch([self.msg(0, 7)], [("decisions", "id","{}")], self.consumer)
        self.producer.abort_transaction.assert_called_once()
        self.producer.send_offsets_to_transaction.assert_not_called()
        self.producer.commit_transaction.assert_not_called()

    def test_duplicate_only_batch_still_commits_offset(self):
        self.pub.commit_batch([self.msg(0, 7)], [], self.consumer)
        self.producer.produce.assert_not_called()
        self.producer.send_offsets_to_transaction.assert_called_once_with([("events",0,8)],"group-meta",16)
        self.producer.commit_transaction.assert_called_once()

    def test_failed_commit_aborts_and_propagates(self):
        self.producer.commit_transaction.side_effect=RuntimeError("uncertain")
        with self.assertRaises(RuntimeError):
            self.pub.commit_batch([self.msg(0, 7)], [], self.consumer)
        self.producer.abort_transaction.assert_called_once()
