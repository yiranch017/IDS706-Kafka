"""Completed 10-second event-time windows and durable serializable model state."""

from datetime import datetime, timezone

from apppulse.model import SequentialModel

WINDOW_SECONDS = 10


class WindowProcessor:
    def __init__(self, state=None):
        state = state or {}
        self.model = SequentialModel(**state.get("model", {}))
        self.bucket = state.get("bucket")
        self.run_id = state.get("run_id")

    def apply(self, event):
        timestamp = datetime.fromisoformat(event["event_time"]).timestamp()
        start = int(timestamp // WINDOW_SECONDS) * WINDOW_SECONDS
        completed = []
        # New generator runs receive independent model state and warm-up.
        if self.run_id != event["run_id"]:
            if self.bucket:
                completed.append(self.close())
            self.model = SequentialModel()
            self.run_id = event["run_id"]
        if self.bucket and start < self.bucket["start"]:
            raise ValueError("Out-of-order event for platform; refusing to corrupt model state")
        if self.bucket and start > self.bucket["start"]:
            completed.append(self.close())
        if not self.bucket:
            self.bucket = {"start": start, "platform": event["platform"], "count": 0,
                           "sum_ms": 0.0, "errors": 0, "incident_count": 0}
        self.bucket["count"] += 1
        self.bucket["sum_ms"] += event["response_time_ms"]
        self.bucket["errors"] += int(not event["success"])
        self.bucket["incident_count"] += int(event["incident"])
        return completed

    def close(self):
        bucket = self.bucket
        actual = bucket["sum_ms"] / bucket["count"]
        # The prediction uses only earlier windows. Ground truth is attached
        # afterwards for evaluation, never passed into the forecasting model.
        result = self.model.observe(actual)
        result.update({"window_start": datetime.fromtimestamp(bucket["start"], timezone.utc).isoformat(),
                       "platform": bucket["platform"], "run_id": self.run_id,
                       "event_count": bucket["count"], "avg_latency_ms": actual,
                       "error_count": bucket["errors"],
                       "ground_truth": bucket["incident_count"] / bucket["count"] >= 0.5})
        self.bucket = None
        return result

    def state(self):
        return {"model": self.model.state(), "bucket": self.bucket, "run_id": self.run_id}
