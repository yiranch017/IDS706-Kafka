CREATE TABLE IF NOT EXISTS raw_events (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    session_id UUID NOT NULL,
    platform TEXT NOT NULL CHECK (platform IN ('web', 'ios', 'android')),
    feature TEXT NOT NULL CHECK (feature IN ('home', 'search', 'details', 'save')),
    event_type TEXT NOT NULL,
    response_time_ms DOUBLE PRECISION NOT NULL CHECK (response_time_ms > 0),
    success BOOLEAN NOT NULL,
    incident BOOLEAN NOT NULL,
    run_id UUID NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence >= 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS raw_event_time_idx ON raw_events (event_time DESC);
CREATE INDEX IF NOT EXISTS raw_run_time_idx ON raw_events (run_id, event_time DESC);

CREATE TABLE IF NOT EXISTS analytics_seen_events (event_id UUID PRIMARY KEY);
CREATE TABLE IF NOT EXISTS stream_state (
    platform TEXT PRIMARY KEY,
    state JSONB NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS window_metrics (
    run_id UUID NOT NULL,
    platform TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    event_count INTEGER NOT NULL,
    avg_latency_ms DOUBLE PRECISION NOT NULL,
    error_count INTEGER NOT NULL,
    forecast_ms DOUBLE PRECISION,
    naive_ms DOUBLE PRECISION,
    upper_ms DOUBLE PRECISION,
    score DOUBLE PRECISION,
    ready BOOLEAN NOT NULL,
    anomaly BOOLEAN NOT NULL,
    ground_truth BOOLEAN NOT NULL,
    PRIMARY KEY (run_id, platform, window_start)
);
CREATE INDEX IF NOT EXISTS window_time_idx ON window_metrics (window_start DESC);
