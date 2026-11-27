from datetime import datetime, timezone

import altair as alt
import pandas as pd
import psycopg
from psycopg.rows import dict_row
import streamlit as st

from apppulse.config import database_url

st.set_page_config(page_title="AppPulse · Live app analytics", page_icon="📡", layout="wide")
st.title("AppPulse")
st.caption("Live app activity, performance, and early signs of a slowdown · Synthetic data")
platform = st.sidebar.selectbox("Platform", ["All", "web", "ios", "android"])
minutes = st.sidebar.selectbox("Recent history", [5, 15, 30, 60], index=1)
st.sidebar.caption("Events refresh every 3 seconds. Model results use completed 10-second windows and a 12-window warm-up.")


def frame(conn, query, params=()):
    # UUID run identifiers filter the SQL query but are not chart variables.
    # Exclude them before Altair serializes datasets to JSON.
    return pd.DataFrame(conn.execute(query, params).fetchall()).drop(columns=["run_id"], errors="ignore")


@st.fragment(run_every="3s")
def live():
    try:
        with psycopg.connect(database_url(), autocommit=True, row_factory=dict_row, connect_timeout=5) as conn:
            latest = conn.execute("SELECT run_id FROM raw_events ORDER BY event_time DESC LIMIT 1").fetchone()
            if latest is None:
                st.info("Waiting for the first app events.")
                return
            run_id = latest["run_id"]
            where = "run_id=%s AND event_time >= now() - (%s * interval '1 minute') AND (%s='All' OR platform=%s)"
            params = (run_id, minutes, platform, platform)
            summary = conn.execute(f"""SELECT count(*) AS n, avg(response_time_ms) AS latency,
                avg((NOT success)::int) AS error_rate, max(event_time) AS latest,
                count(*) FILTER (WHERE event_time >= now() - interval '1 minute') AS recent
                FROM raw_events WHERE {where}""", params).fetchone()
            traffic = frame(conn, f"""SELECT date_bin(interval '10 seconds', event_time, timestamptz '2000-01-01') AS time,
                platform, count(*) AS events FROM raw_events WHERE {where} GROUP BY 1,2 ORDER BY 1""", params)
            features = frame(conn, f"SELECT feature, count(*) AS events FROM raw_events WHERE {where} GROUP BY feature", params)
            windows = frame(conn, """SELECT * FROM window_metrics WHERE run_id=%s
                AND window_start >= now() - (%s * interval '1 minute')
                AND (%s='All' OR platform=%s) ORDER BY window_start""", params)
            recent = frame(conn, f"""SELECT event_time, platform, feature, response_time_ms, success
                FROM raw_events WHERE {where} ORDER BY event_time DESC LIMIT 12""", params)
    except (psycopg.Error, RuntimeError):
        st.error("The data connection is unavailable. The dashboard will retry automatically.")
        return

    if not summary["n"]:
        st.info("No events in this time range.")
        return
    age = (datetime.now(timezone.utc) - summary["latest"]).total_seconds()
    if age > 15:
        st.warning(f"Stream paused or delayed · latest event {age:.0f} seconds ago")
    else:
        st.caption(f"● Live · latest event {age:.1f}s ago · refreshed {datetime.now(timezone.utc):%H:%M:%S} UTC")
    columns = st.columns(4)
    for column, label, value in zip(columns,
            ("Events in range", "Events / last minute", "Average response", "Error rate"),
            (f'{summary["n"]:,}', f'{summary["recent"]:,}', f'{summary["latency"]:.0f} ms', f'{summary["error_rate"]:.1%}')):
        column.metric(label, value)

    left, right = st.columns([2, 1])
    with left:
        st.subheader("Activity over time")
        st.altair_chart(alt.Chart(traffic).mark_line(point=True).encode(
            x=alt.X("time:T", title="Event time (UTC)", scale=alt.Scale(type="utc")), y=alt.Y("events:Q", title="Events / 10 seconds"),
            color="platform:N", tooltip=["time:T", "platform:N", "events:Q"]), use_container_width=True)
    with right:
        st.subheader("Features used")
        st.altair_chart(alt.Chart(features).mark_bar(cornerRadiusEnd=4).encode(
            x=alt.X("events:Q", title="Events"), y=alt.Y("feature:N", sort="-x", title=None),
            tooltip=["feature:N", "events:Q"]), use_container_width=True)

    st.subheader("Response time by platform")
    if windows.empty:
        st.info("Waiting for a completed 10-second window.")
    else:
        st.altair_chart(alt.Chart(windows).mark_line(point=True).encode(
            x=alt.X("window_start:T", title="Window start (UTC)", scale=alt.Scale(type="utc")),
            y=alt.Y("avg_latency_ms:Q", title="Mean response time (ms)"), color="platform:N",
            tooltip=["window_start:T", "platform:N", "avg_latency_ms:Q", "event_count:Q"]), use_container_width=True)

        st.subheader("Sequential slowdown detection")
        st.caption("The forecast and upper threshold use previous windows only. A red point indicates an unusually slow window after warm-up.")
        # Separate platform panels prevent predictions from different sequences
        # being joined into a single misleading line.
        for name in windows["platform"].unique():
            selected = windows[windows["platform"] == name]
            series = selected.melt(id_vars=["window_start"], value_vars=["avg_latency_ms", "forecast_ms", "upper_ms"],
                                   var_name="series", value_name="milliseconds")
            base = alt.Chart(series).mark_line().encode(
                x=alt.X("window_start:T", title="Window start (UTC)", scale=alt.Scale(type="utc")),
                y=alt.Y("milliseconds:Q", title="Response time (ms)"), color="series:N",
                strokeDash="series:N", tooltip=["window_start:T", "series:N", "milliseconds:Q"])
            alerts = alt.Chart(selected[selected["anomaly"]]).mark_point(color="#e45756", size=100).encode(
                x="window_start:T", y="avg_latency_ms:Q", tooltip=["window_start:T", "avg_latency_ms:Q", "score:Q"])
            st.altair_chart((base + alerts).properties(title=name, height=190), use_container_width=True)
        scored = windows[windows["ready"]]
        if not scored.empty:
            tp = int((scored["anomaly"] & scored["ground_truth"]).sum())
            fp = int((scored["anomaly"] & ~scored["ground_truth"]).sum())
            fn = int((~scored["anomaly"] & scored["ground_truth"]).sum())
            precision = f"{tp / (tp + fp):.1%}" if tp + fp else "—"
            recall = f"{tp / (tp + fn):.1%}" if tp + fn else "—"
            st.caption(f"Scored windows: {len(scored)} · Alerts: {tp + fp} · Precision: {precision} · Recall: {recall}. Ground truth comes from simulated incidents and is used only for evaluation.")
        else:
            st.info("Model warming up: 12 completed windows per platform are required before alerts.")
        st.dataframe(windows[windows["anomaly"]][["window_start", "platform", "avg_latency_ms", "forecast_ms", "score"]].tail(20),
                     hide_index=True, use_container_width=True)
    with st.expander("Recent events"):
        st.dataframe(recent, hide_index=True, use_container_width=True)


live()
