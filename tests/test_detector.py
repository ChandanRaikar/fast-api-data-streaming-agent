import math
import unittest
from stream_agent.detector import Baseline, evaluate
from stream_agent.models import Event


def event(value):
    return Event(source="sensor-1", metric="temperature", value=value)


def score(value, baseline):
    return evaluate(event(value), baseline, warmup=4, threshold=4, min_std=0.1)


class DetectorTests(unittest.TestCase):
    def test_online_mean_and_variance(self):
        b = Baseline()
        for x in (2, 4, 4, 4, 5, 5, 7, 9):
            b = b.update(x)
        self.assertEqual(b.count, 8)
        self.assertAlmostEqual(b.mean, 5)
        self.assertAlmostEqual(b.std, math.sqrt(32 / 7))

    def test_warmup_then_normal(self):
        b = Baseline()
        for x in (99, 101, 100, 100):
            d, b = score(x, b)
            self.assertEqual(d.status, "warming_up")
            self.assertIsNone(d.z_score)
        d, b = score(100, b)
        self.assertEqual(d.status, "normal")
        self.assertEqual(b.count, 5)

    def test_positive_and_negative_outliers_do_not_poison_baseline(self):
        b = Baseline(10, 100, 9)
        for x in (120, 80):
            d, updated = score(x, b)
            self.assertEqual(d.status, "anomaly")
            self.assertEqual(d.severity, "critical")
            self.assertEqual(updated, b)

    def test_warning_threshold(self):
        d, _ = score(105, Baseline(10, 100, 9))
        self.assertEqual(d.severity, "warning")
        self.assertEqual(d.z_score, 5)

    def test_constant_baseline_std_floor(self):
        d, b = score(100, Baseline(20, 100, 0))
        self.assertEqual(d.status, "normal")
        self.assertEqual(b.count, 21)
        d, _ = score(101, b)
        self.assertEqual(d.status, "anomaly")


if __name__ == "__main__":
    unittest.main()
