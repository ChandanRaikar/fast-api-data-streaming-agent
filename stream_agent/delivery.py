"""Pure helpers for Redis record provenance and duplicate detection."""
from dataclasses import dataclass
import json


class EventConflict(ValueError):
    pass


class CapacityExceeded(ValueError):
    pass


@dataclass(frozen=True)
class StoredDecision:
    decision: object
    emit: bool


def record_id(msg):
    return f"{msg.topic()}:{msg.partition()}:{msg.offset()}"


def envelope(model, origin):
    return json.dumps({"origin": origin, "data": model.model_dump(mode="json")}, separators=(",", ":"))


def decode_envelope(raw, model, origin):
    parsed = json.loads(raw)
    # v0.1 raw records cannot establish provenance. Do not silently guess.
    if not isinstance(parsed, dict) or "origin" not in parsed or "data" not in parsed:
        raise RuntimeError("Legacy or corrupted state; follow the migration runbook")
    return StoredDecision(model.model_validate(parsed["data"]), origin is None or origin == parsed["origin"])
