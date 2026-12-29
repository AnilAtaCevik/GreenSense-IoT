-- GreenSense IoT project: SQLite schema (single database file, WAL mode)

-- Original dataset that the simulator replays. Never written by the subscriber.
CREATE TABLE IF NOT EXISTS source_readings (
    event_id   TEXT PRIMARY KEY,
    device_id  TEXT NOT NULL,
    timestamp  TEXT NOT NULL,          -- original (source) time, ISO-8601 UTC
    metric     TEXT NOT NULL,
    value      REAL,                   -- NULL = deliberately missing measurement
    unit       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_source_order ON source_readings (timestamp, device_id, metric);

-- Readings that arrived over MQTT and passed validation (written by subscriber.py only).
CREATE TABLE IF NOT EXISTS received_readings (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id         TEXT NOT NULL UNIQUE,   -- UNIQUE => duplicate protection
    device_id        TEXT NOT NULL,
    timestamp        TEXT NOT NULL,          -- replay-clock time stamped by simulator
    source_timestamp TEXT,                   -- original dataset time (optional)
    metric           TEXT NOT NULL,
    value            REAL NOT NULL,
    unit             TEXT NOT NULL,
    topic            TEXT NOT NULL,
    received_at      TEXT NOT NULL           -- wall clock time at the subscriber
);
CREATE INDEX IF NOT EXISTS idx_recv_metric_time ON received_readings (metric, timestamp);
CREATE INDEX IF NOT EXISTS idx_recv_device ON received_readings (device_id, metric, id);

-- Messages that were refused (malformed, out of range, duplicate, missing value ...).
CREATE TABLE IF NOT EXISTS rejected_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at TEXT NOT NULL,
    topic       TEXT NOT NULL,
    reason      TEXT NOT NULL,
    payload     TEXT
);

-- Alerts raised by the rule engine (threshold rules and the no-data rule).
CREATE TABLE IF NOT EXISTS alerts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    device_id  TEXT NOT NULL,
    metric     TEXT,
    rule       TEXT NOT NULL,
    severity   TEXT NOT NULL,
    message    TEXT NOT NULL,
    value      REAL,
    threshold  REAL,
    event_id   TEXT
);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts (id);

-- Current liveness of every device (online / offline).
CREATE TABLE IF NOT EXISTS device_status (
    device_id TEXT PRIMARY KEY,
    status    TEXT NOT NULL,
    last_seen TEXT,
    updated_at TEXT NOT NULL
);

-- Important system events (connect, disconnect, gaps, recoveries). Mirrors logs/events.log.
CREATE TABLE IF NOT EXISTS system_events (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    ts        TEXT NOT NULL,
    component TEXT NOT NULL,
    level     TEXT NOT NULL,
    message   TEXT NOT NULL
);
