"""Accelerated event-time evaluation; does not claim to exercise Kafka."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from apppulse.events import EventSource
from apppulse.processing import WindowProcessor


def evaluate(seed, seconds=1200):
    source = EventSource(seed=seed, run_id="e481303a-7a67-4d25-a1a8-84c011a7d998")
    processors = {}
    results = []
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for sequence in range(seconds * 10):
        elapsed = sequence / 10
        event = source.event(sequence, elapsed, start + timedelta(seconds=elapsed))
        processor = processors.setdefault(event["platform"], WindowProcessor())
        results.extend(processor.apply(event))
    # The last open window is not scored until a later event closes it.
    scored = [row for row in results if row["ready"]]
    normal = [row for row in scored if not row["ground_truth"]]
    tp = sum(row["anomaly"] and row["ground_truth"] for row in scored)
    fp = sum(row["anomaly"] and not row["ground_truth"] for row in scored)
    fn = sum(not row["anomaly"] and row["ground_truth"] for row in scored)

    def mae(rows, field):
        return round(sum(abs(row["avg_latency_ms"] - row[field]) for row in rows) / len(rows), 3) if rows else None

    return {"seed": seed, "simulated_seconds": seconds, "events": seconds * 10,
            "scored_windows": len(scored), "true_positive": tp, "false_positive": fp,
            "false_negative": fn, "precision": tp / (tp + fp) if tp + fp else None,
            "recall": tp / (tp + fn) if tp + fn else None,
            "model_mae_all_ms": mae(scored, "forecast_ms"),
            "naive_mae_all_ms": mae(scored, "naive_ms"),
            "model_mae_normal_ms": mae(normal, "forecast_ms"),
            "naive_mae_normal_ms": mae(normal, "naive_ms")}


def main():
    report = {"scope": "Accelerated offline simulation of the actual generator, window processor, and model; excludes Kafka, PostgreSQL, dashboard, and wall-clock uptime.",
              "parameters": {"window_seconds": 10, "warmup_windows": 12, "alpha": 0.15,
                             "threshold_sigma": 3.5, "minimum_log_margin": 0.25},
              "results": [evaluate(seed) for seed in (7, 42, 2026)]}
    path = Path("reports/model_evaluation.json")
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
