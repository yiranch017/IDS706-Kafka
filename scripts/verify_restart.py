"""Post-restart progress check; uses only the current run."""

import time
from apppulse.database import connect


def main():
    with connect() as conn:
        run_id = conn.execute("SELECT run_id FROM raw_events ORDER BY event_time DESC LIMIT 1").fetchone()[0]
        def read():
            return conn.execute("""SELECT
                (SELECT count(*) FROM raw_events WHERE run_id=%s),
                (SELECT count(*) FROM window_metrics WHERE run_id=%s),
                (SELECT count(*) FROM analytics_seen_events a JOIN raw_events r USING(event_id) WHERE r.run_id=%s)
                """, (run_id, run_id, run_id)).fetchone()
        before = read()
        time.sleep(30)
        after = read()
        assert all(a > b for a, b in zip(after, before)), f"No progress after consumer restart: {before} -> {after}"
        print(f"Consumer restart passed: events/windows/processed {before} -> {after}")


if __name__ == "__main__":
    main()
