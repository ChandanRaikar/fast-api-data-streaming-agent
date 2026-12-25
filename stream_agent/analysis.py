"""Optional advisory LLM, isolated from the high-throughput detector."""
import json
import logging
from stream_agent.config import Settings
from stream_agent.models import Decision, Insight

log = logging.getLogger(__name__)


def rule_based(decision: Decision) -> Insight:
    event = decision.event
    direction = "above" if event.value >= (decision.baseline_mean or 0) else "below"
    return Insight(
        event_id=event.event_id, source=event.source, metric=event.metric,
        severity=decision.severity,
        summary=f"{event.metric} on {event.source} is {abs(decision.z_score or 0):.1f} standard deviations {direction} its baseline.",
        recommendation="Verify sensor or upstream data quality, compare related metrics, and investigate recent changes before acting.",
        method="rule_based",
    )


def analyze(decision: Decision, config: Settings) -> Insight:
    if decision.status != "anomaly":
        raise ValueError("Only anomalous decisions can be analyzed")
    fallback = rule_based(decision)
    if not (config.ai_base_url and config.ai_model):
        return fallback
    try:
        import httpx
        headers = {"Authorization": f"Bearer {config.ai_api_key}"} if config.ai_api_key else {}
        # Deliberately omit source names, tags, and other potentially untrusted text.
        facts = {"value": decision.event.value, "mean": decision.baseline_mean,
                 "std": decision.baseline_std, "z_score": decision.z_score,
                 "severity": decision.severity, "samples": decision.baseline_samples}
        response = httpx.post(
            config.ai_base_url.rstrip("/") + "/chat/completions",
            headers=headers, timeout=config.ai_timeout, follow_redirects=False,
            json={"model": config.ai_model, "temperature": 0.2, "max_tokens": 350,
                  "messages": [
                      {"role": "system", "content": "You are a data monitoring assistant. Interpret numeric anomaly facts only. Do not invent causes or claim actions occurred. Return JSON with keys summary and recommendation, both short strings."},
                      {"role": "user", "content": json.dumps(facts)}]},
        )
        response.raise_for_status()
        result = json.loads(response.json()["choices"][0]["message"]["content"])
        summary, recommendation = result["summary"], result["recommendation"]
        if not isinstance(summary, str) or not isinstance(recommendation, str) or not summary.strip() or not recommendation.strip():
            raise ValueError("Invalid LLM response")
        return fallback.model_copy(update={"summary": summary[:1000], "recommendation": recommendation[:1000], "method": "llm"})
    except Exception as exc:
        log.warning("AI analysis unavailable (%s); using rule-based insight", type(exc).__name__)
        return fallback
