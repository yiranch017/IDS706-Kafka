import json
import unittest
from datetime import datetime, timedelta, timezone

from apppulse.events import EventSource, FIELDS, validate
from apppulse.model import SequentialModel
from apppulse.processing import WindowProcessor
from scripts.evaluate import evaluate


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.source = EventSource(42, "e481303a-7a67-4d25-a1a8-84c011a7d998")
        self.start = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def event(self, i):
        return self.source.event(i, i / 10, self.start + timedelta(seconds=i / 10))

    def test_schema_and_unique_ids_over_five_minutes(self):
        events = [self.event(i) for i in range(3100)]
        self.assertEqual(len({e["event_id"] for e in events}), 3100)
        self.assertEqual(set(events[0]), set(FIELDS))
        self.assertEqual({e["platform"] for e in events}, {"web", "ios", "android"})
        self.assertTrue(any(e["incident"] for e in events))

    def test_reproducible_source(self):
        other = EventSource(42, str(self.source.run_id))
        self.assertEqual(self.event(0), other.event(0, 0, self.start))

    def test_schema_rejects_nan_and_missing_timezone(self):
        event = self.event(0)
        event["response_time_ms"] = float("nan")
        with self.assertRaises(ValueError):
            validate(event)
        event = self.event(1)
        event["event_time"] = "2026-01-01T00:00:00"
        with self.assertRaises(ValueError):
            validate(event)

    def test_forecast_uses_only_prior_observations(self):
        model = SequentialModel()
        for _ in range(20):
            model.observe(200)
        before = model.state()
        result = model.observe(800)
        self.assertAlmostEqual(result["forecast_ms"], 200)
        self.assertTrue(result["anomaly"])
        self.assertEqual(model.level, before["level"])

    def test_warmup_has_no_alerts(self):
        model = SequentialModel()
        for i in range(12):
            self.assertFalse(model.observe(200 + i)["ready"])
        self.assertTrue(model.observe(212)["ready"])

    def test_window_values_and_label_separation(self):
        processor = WindowProcessor()
        first = self.event(0)
        processor.apply(first)
        next_event = dict(first, event_id=self.event(1)["event_id"],
                          event_time=(self.start + timedelta(seconds=10)).isoformat())
        row = processor.apply(next_event)[0]
        self.assertEqual(row["event_count"], 1)
        self.assertEqual(row["avg_latency_ms"], first["response_time_ms"])
        self.assertIsNone(row["forecast_ms"])
        # Labels can change evaluation, but never model output or model state.
        a, b = WindowProcessor(), WindowProcessor()
        a.apply(first)
        b.apply(dict(first, incident=not first["incident"]))
        a.apply(next_event)
        b.apply(next_event)
        self.assertEqual(a.model.state(), b.model.state())

    def test_restart_state_matches_uninterrupted_processing(self):
        active = WindowProcessor()
        events = []
        for i in range(400):
            event = self.event(i)
            if event["platform"] == "web":
                events.append(event)
        for event in events[:37]:
            active.apply(event)
        resumed = WindowProcessor(json.loads(json.dumps(active.state())))
        for event in events[37:]:
            self.assertEqual(active.apply(event), resumed.apply(event))
        self.assertEqual(active.state(), resumed.state())

    def test_out_of_order_events_are_rejected(self):
        processor = WindowProcessor()
        event = self.event(0)
        processor.apply(dict(event, event_time=(self.start + timedelta(seconds=20)).isoformat()))
        with self.assertRaises(ValueError):
            processor.apply(event)

    def test_new_run_resets_model(self):
        processor = WindowProcessor()
        event = self.event(0)
        processor.apply(event)
        for _ in range(30):
            processor.model.observe(200)
        event["run_id"] = "34803961-d6cf-49ce-b972-a7cbf94204ab"
        processor.apply(event)
        self.assertEqual(processor.model.count, 0)
        self.assertEqual(processor.run_id, event["run_id"])

    def test_heldout_synthetic_incident_detection(self):
        result = evaluate(2026, seconds=600)
        self.assertGreaterEqual(result["precision"], 0.8)
        self.assertGreaterEqual(result["recall"], 0.8)


if __name__ == "__main__":
    unittest.main()
