"""Reproducible, stateful synthetic app sessions."""

import math
import random
import uuid
from datetime import datetime, timedelta, timezone

PLATFORMS = ("web", "ios", "android")
FEATURES = ("home", "search", "details", "save")
FIELDS = ("event_id", "event_time", "session_id", "platform", "feature",
          "event_type", "response_time_ms", "success", "incident", "run_id", "sequence")


def validate(event):
    if set(event) != set(FIELDS):
        raise ValueError("Event fields do not match the AppPulse schema")
    uuid.UUID(event["event_id"])
    uuid.UUID(event["session_id"])
    uuid.UUID(event["run_id"])
    timestamp = datetime.fromisoformat(event["event_time"])
    if timestamp.utcoffset() != timedelta(0):
        raise ValueError("event_time must include a UTC offset")
    if event["platform"] not in PLATFORMS or event["feature"] not in FEATURES:
        raise ValueError("Unknown platform or feature")
    if event["event_type"] != f'{event["feature"]}_request':
        raise ValueError("Feature and event type disagree")
    if type(event["response_time_ms"]) not in (int, float) or not math.isfinite(event["response_time_ms"]) or event["response_time_ms"] <= 0:
        raise ValueError("Response time must be finite and positive")
    if type(event["success"]) is not bool or type(event["incident"]) is not bool:
        raise ValueError("success and incident must be booleans")
    if type(event["sequence"]) is not int or event["sequence"] < 0:
        raise ValueError("sequence must be a nonnegative integer")
    return event


class EventSource:
    def __init__(self, seed=42, run_id=None):
        self.rng = random.Random(seed)
        self.run_id = uuid.UUID(run_id) if run_id else uuid.uuid4()
        self.sessions = {}

    def event(self, sequence, elapsed, timestamp):
        platform = self.rng.choices(PLATFORMS, weights=(0.45, 0.30, 0.25))[0]
        slot = (platform, self.rng.randrange(24))
        if slot not in self.sessions or self.sessions[slot][1] >= len(FEATURES):
            self.sessions[slot] = (str(uuid.uuid5(self.run_id, f"session:{sequence}")), 0)
        session_id, stage = self.sessions[slot]
        feature = FEATURES[stage]
        self.sessions[slot] = (session_id, stage + 1)
        phase = elapsed % 600
        incident = ((platform == "android" and 180 <= phase < 220)
                    or (platform == "web" and 360 <= phase < 400)
                    or (platform == "ios" and 480 <= phase < 510))
        baseline = {"web": 180, "ios": 220, "android": 260}[platform]
        feature_factor = {"home": 0.8, "search": 1.35, "details": 1.1, "save": 0.9}[feature]
        slow_change = 1 + 0.07 * math.sin(elapsed / 180)
        latency = self.rng.lognormvariate(math.log(baseline * feature_factor * slow_change), 0.18)
        if incident:
            latency *= 3.5
        return validate({
            "event_id": str(uuid.uuid5(self.run_id, f"event:{sequence}")),
            "event_time": timestamp.astimezone(timezone.utc).isoformat(),
            "session_id": session_id, "platform": platform, "feature": feature,
            "event_type": f"{feature}_request", "response_time_ms": round(latency, 2),
            "success": self.rng.random() >= (0.16 if incident else 0.015),
            "incident": incident, "run_id": str(self.run_id), "sequence": sequence,
        })
