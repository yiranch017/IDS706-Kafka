"""One-step exponential smoothing forecasts with past-error anomaly scoring."""

import math
from dataclasses import asdict, dataclass


@dataclass
class SequentialModel:
    level: float | None = None
    variance: float = 0.0036
    previous: float | None = None
    count: int = 0
    alpha: float = 0.15
    warmup: int = 12

    def observe(self, actual):
        """Score against the previous state, then update; no labels are accepted."""
        if actual <= 0 or not math.isfinite(actual):
            raise ValueError("Model observations must be finite and positive")
        value = math.log(actual)
        forecast = math.exp(self.level) if self.level is not None else None
        ready = self.count >= self.warmup
        sigma = math.sqrt(max(self.variance, 0.0036))
        residual = value - self.level if self.level is not None else 0.0
        score = residual / sigma if forecast is not None else None
        upper = math.exp(self.level + max(3.5 * sigma, 0.25)) if forecast is not None else None
        anomaly = bool(ready and actual > upper)
        result = {"forecast_ms": forecast, "naive_ms": self.previous,
                  "upper_ms": upper, "score": score, "ready": ready, "anomaly": anomaly}
        if self.level is None:
            self.level = value
        elif not anomaly:
            self.level += self.alpha * residual
            self.variance = 0.9 * self.variance + 0.1 * residual * residual
        # Freeze the baseline during detected incidents so a prolonged slowdown
        # does not immediately become the expected level.
        self.previous = actual
        self.count += 1
        return result

    def state(self):
        return asdict(self)
