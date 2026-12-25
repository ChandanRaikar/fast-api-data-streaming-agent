"""Constant-memory online Gaussian baseline using Welford's algorithm."""
from dataclasses import dataclass
from math import sqrt
from stream_agent.models import Event, Decision


@dataclass(frozen=True)
class Baseline:
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0

    @property
    def std(self):
        return sqrt(max(0.0, self.m2 / (self.count - 1))) if self.count > 1 else 0.0

    def update(self, x: float):
        n = self.count + 1
        delta = x - self.mean
        mean = self.mean + delta / n
        return Baseline(n, mean, self.m2 + delta * (x - mean))


def evaluate(event: Event, baseline: Baseline, *, warmup: int, threshold: float,
             min_std: float) -> tuple[Decision, Baseline]:
    """Score against previous observations, never train on flagged outliers."""
    ready = baseline.count >= warmup
    z = (event.value - baseline.mean) / max(baseline.std, min_std) if ready else None
    anomalous = z is not None and abs(z) >= threshold
    status = "anomaly" if anomalous else "normal" if ready else "warming_up"
    severity = "critical" if anomalous and abs(z) >= threshold * 2 else "warning" if anomalous else "info"
    decision = Decision(event=event, status=status, z_score=z,
                        baseline_mean=baseline.mean if baseline.count else None,
                        baseline_std=baseline.std if baseline.count > 1 else None,
                        baseline_samples=baseline.count, severity=severity)
    return decision, baseline if anomalous else baseline.update(event.value)
