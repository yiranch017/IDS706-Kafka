"""Five-minute acceptance check against an actual running Kafka/DB stack."""

import argparse
import json
import time
from datetime import datetime, timezone

from psycopg.rows import dict_row

from apppulse.database import connect, process_event, store_event
from apppulse.events import FIELDS


def snapshot(conn, run_id=None):
    return conn.execute("""SELECT count(*) AS rows, max(event_time) AS latest,
        percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at-event_time)) AS p95_lag
        FROM raw_events WHERE (%s::uuid IS NULL OR run_id=%s::uuid)""", (run_id, run_id)).fetchone()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=310)
    args = parser.parse_args()
    if args.seconds < 300:
        parser.error("Acceptance requires at least 300 seconds")
    with connect() as conn:
        conn.row_factory = dict_row
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            first = snapshot(conn)
            if first["rows"]:
                break
            time.sleep(1)
        else:
            raise RuntimeError("No events arrived within 60 seconds")
        run_id = conn.execute("SELECT run_id FROM raw_events ORDER BY event_time DESC LIMIT 1").fetchone()["run_id"]
        first = snapshot(conn, run_id)
        previous = first["rows"]
        start = time.monotonic()
        observations = []
        while time.monotonic() - start < args.seconds:
            time.sleep(max(0, min(10, args.seconds - (time.monotonic() - start))))
            current = snapshot(conn, run_id)
            age = (datetime.now(timezone.utc) - current["latest"]).total_seconds()
            if current["rows"] <= previous or age > 15:
                raise AssertionError("Stream stopped growing or became stale")
            previous = current["rows"]
            observations.append({"elapsed_seconds": round(time.monotonic()-start, 1),
                                 "rows": previous, "latest_event_age_seconds": round(age, 3)})
            print(json.dumps(observations[-1]), flush=True)
        metrics = conn.execute("""SELECT count(*) AS windows,
            count(*) FILTER (WHERE ready) AS scored,
            count(*) FILTER (WHERE anomaly) AS alerts FROM window_metrics WHERE run_id=%s""", (run_id,)).fetchone()
        assert metrics["windows"] > 0 and metrics["scored"] > 0, "Analytics did not produce scored windows"
        assert metrics["alerts"] > 0, "Expected a synthetic incident alert after minute three"
        assert current["p95_lag"] < 5, "95th-percentile source-to-database latency exceeds five seconds"
        # Verify database redelivery handling using an event already processed
        # by both groups. PostgreSQL counts and model state must not be updated.
        row = conn.execute("""SELECT r.* FROM raw_events r JOIN analytics_seen_events a USING(event_id)
            ORDER BY event_time DESC LIMIT 1""").fetchone()
        assert row is not None
        event = {field: row[field] for field in FIELDS}
        for field in ("event_id", "session_id", "run_id"):
            event[field] = str(event[field])
        event["event_time"] = event["event_time"].isoformat()
        # A tuple-row connection is required by the database processing helper.
        with connect() as write_conn:
            store_event(write_conn, event)
            assert process_event(write_conn, event) == []
        print(json.dumps({"status": "passed", "wall_seconds": round(time.monotonic()-start, 1),
                          "new_rows": current["rows"] - first["rows"],
                          "p95_source_to_database_seconds": float(current["p95_lag"]),
                          "metrics": metrics, "duplicate_redelivery": "passed",
                          "scope": "Live Kafka and PostgreSQL; dashboard rendering must also be checked in a browser."}), flush=True)


if __name__ == "__main__":
    main()
