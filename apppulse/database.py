import psycopg
from psycopg.types.json import Jsonb

from apppulse.config import database_url
from apppulse.events import FIELDS
from apppulse.processing import WindowProcessor

METRIC_FIELDS = ("run_id", "platform", "window_start", "event_count", "avg_latency_ms",
                 "error_count", "forecast_ms", "naive_ms", "upper_ms", "score",
                 "ready", "anomaly", "ground_truth")
INSERT_EVENT = f"INSERT INTO raw_events ({', '.join(FIELDS)}) VALUES ({', '.join(['%s'] * len(FIELDS))}) ON CONFLICT (event_id) DO NOTHING"
INSERT_METRIC = f"INSERT INTO window_metrics ({', '.join(METRIC_FIELDS)}) VALUES ({', '.join(['%s'] * len(METRIC_FIELDS))}) ON CONFLICT DO NOTHING"


def connect():
    return psycopg.connect(database_url(), autocommit=True, connect_timeout=10)


def store_event(conn, event):
    with conn.transaction():
        conn.execute(INSERT_EVENT, tuple(event[field] for field in FIELDS))


def process_event(conn, event):
    with conn.transaction():
        new = conn.execute("INSERT INTO analytics_seen_events VALUES (%s) ON CONFLICT DO NOTHING RETURNING event_id",
                           (event["event_id"],)).fetchone()
        if new is None:
            return []
        conn.execute("INSERT INTO stream_state (platform) VALUES (%s) ON CONFLICT DO NOTHING",
                     (event["platform"],))
        state = conn.execute("SELECT state FROM stream_state WHERE platform=%s FOR UPDATE",
                             (event["platform"],)).fetchone()[0]
        processor = WindowProcessor(state)
        results = processor.apply(event)
        for result in results:
            conn.execute(INSERT_METRIC, tuple(result[field] for field in METRIC_FIELDS))
        conn.execute("UPDATE stream_state SET state=%s WHERE platform=%s",
                     (Jsonb(processor.state()), event["platform"]))
        return results
