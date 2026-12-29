"""Shared core of the GreenSense IoT project.

Everything that is independent of the MQTT transport lives here so that it can be
unit-tested without a broker:

* configuration / .env loading
* SQLite helpers (schema is in sql/schema.sql)
* structured logging + ``system_events`` table
* message validation (security: every field is checked)
* configurable rule engine (threshold rules)
* ``Ingestor``: validate -> store -> status -> gap detection -> alerts -> no-data watchdog
"""
from __future__ import annotations

import json
import logging
import math
import operator
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Callable, Optional

ROOT = Path(__file__).resolve().parent


# --------------------------------------------------------------------------- config
def load_env(path: Optional[Path] = None) -> None:
    """Load KEY=VALUE pairs from .env into os.environ (never overrides real env vars)."""
    path = Path(path or ROOT / ".env")
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        os.environ.setdefault(key.strip(), val.strip())


def load_config(path: Optional[str] = None) -> dict:
    path = Path(path or os.environ.get("IOT_CONFIG") or ROOT / "config" / "config.json")
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def resolve(p: str) -> Path:
    """Resolve a config path relative to the project root."""
    path = Path(p)
    return path if path.is_absolute() else ROOT / path


def mqtt_credentials(role: str) -> tuple[Optional[str], Optional[str]]:
    """Credentials come from environment / .env (never from config.json or source code)."""
    pw = os.environ.get(f"IOT_{role.upper()}_PASSWORD")
    return (role, pw) if pw else (None, None)


# --------------------------------------------------------------------------- time
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def to_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp; naive values are treated as UTC. Raises ValueError."""
    if not isinstance(value, str) or not value or len(value) > 40:
        raise ValueError("timestamp must be a short ISO-8601 string")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


# --------------------------------------------------------------------------- database
def connect(db_path: str) -> sqlite3.Connection:
    path = resolve(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=15000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript((ROOT / "sql" / "schema.sql").read_text(encoding="utf-8"))
    conn.commit()


# --------------------------------------------------------------------------- logging
def setup_logging(cfg: dict, name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(getattr(logging, cfg.get("logging", {}).get("level", "INFO")))
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    log_path = resolve(cfg.get("logging", {}).get("file", "logs/events.log"))
    log_path.parent.mkdir(parents=True, exist_ok=True)
    fh = RotatingFileHandler(log_path, maxBytes=1_000_000, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.propagate = False
    return logger


def log_event(conn: Optional[sqlite3.Connection], logger: logging.Logger, component: str,
              level: str, message: str) -> None:
    """Write an important event to the log file AND the system_events table."""
    logger.log(getattr(logging, level.upper(), logging.INFO), message)
    if conn is not None:
        try:
            conn.execute("INSERT INTO system_events (ts, component, level, message) VALUES (?,?,?,?)",
                         (utc_now_iso(), component, level.upper(), message))
            conn.commit()
        except sqlite3.Error:  # logging must never crash the pipeline
            logger.exception("could not persist system event")


# --------------------------------------------------------------------------- topics
def topic_for(cfg: dict, device_id: str, metric: str) -> str:
    return f"{cfg['mqtt']['base_topic']}/{device_id}/{metric}"


# --------------------------------------------------------------------------- validation
DEVICE_RE = re.compile(r"^[a-z0-9_-]{1,32}$")
EVENT_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
REQUIRED_FIELDS = ("event_id", "device_id", "timestamp", "metric", "value", "unit")


class ValidationError(Exception):
    """Raised with a short human readable reason when a message is refused."""


def validate_message(topic: str, payload: bytes, cfg: dict) -> dict:
    """Validate a raw MQTT message. Returns a normalised record or raises ValidationError."""
    max_bytes = cfg["ingest"]["max_payload_bytes"]
    if len(payload) > max_bytes:
        raise ValidationError(f"payload too large ({len(payload)} > {max_bytes} bytes)")
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ValidationError("payload is not valid UTF-8 JSON")
    if not isinstance(data, dict):
        raise ValidationError("payload must be a JSON object")

    for field in REQUIRED_FIELDS:
        if field not in data:
            raise ValidationError(f"missing field: {field}")

    if data["value"] is None:
        raise ValidationError("missing measurement (value is null)")

    event_id, device_id = data["event_id"], data["device_id"]
    metric, unit = data["metric"], data["unit"]
    if not isinstance(event_id, str) or not EVENT_RE.match(event_id):
        raise ValidationError("invalid event_id")
    if not isinstance(device_id, str) or not DEVICE_RE.match(device_id):
        raise ValidationError("invalid device_id")
    if not isinstance(metric, str) or metric not in cfg["metrics"]:
        raise ValidationError(f"unknown metric: {str(metric)[:30]}")
    spec = cfg["metrics"][metric]
    if unit != spec["unit"]:
        raise ValidationError(f"unit mismatch for {metric}: expected {spec['unit']}")

    value = data["value"]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValidationError("value must be a number")
    value = float(value)
    if not math.isfinite(value):
        raise ValidationError("value is not finite")
    if not spec["min"] <= value <= spec["max"]:
        raise ValidationError(f"value out of plausible range [{spec['min']}, {spec['max']}]: {value}")

    try:
        ts = to_iso(parse_ts(data["timestamp"]))
        src = data.get("source_timestamp")
        src_iso = to_iso(parse_ts(src)) if src is not None else None
    except (ValueError, TypeError):
        raise ValidationError("invalid timestamp")

    # topic must agree with the payload (prevents a client spoofing another device)
    parts = topic.split("/")
    base = cfg["mqtt"]["base_topic"].split("/")
    if len(parts) != len(base) + 2 or parts[: len(base)] != base:
        raise ValidationError("unexpected topic")
    if parts[-2] != device_id or parts[-1] != metric:
        raise ValidationError("topic does not match payload (device/metric)")

    return {"event_id": event_id, "device_id": device_id, "timestamp": ts, "source_timestamp": src_iso,
            "metric": metric, "value": value, "unit": unit, "topic": topic}


# --------------------------------------------------------------------------- rules
_OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}


def evaluate_rules(rules: list[dict], record: dict) -> list[dict]:
    """Return every configured threshold rule that the record violates."""
    return [r for r in rules
            if r["metric"] == record["metric"] and _OPS[r["operator"]](record["value"], r["threshold"])]


# --------------------------------------------------------------------------- ingestion
class Ingestor:
    """Transport-independent ingestion pipeline used by subscriber.py (and by the tests)."""

    def __init__(self, conn: sqlite3.Connection, cfg: dict, logger: Optional[logging.Logger] = None,
                 now_fn: Callable[[], float] = time.time):
        self.conn, self.cfg = conn, cfg
        self.log = logger or logging.getLogger("ingestor")
        self.now = now_fn
        self.lock = threading.RLock()
        self.devices: list[str] = list(cfg["dataset"]["devices"])
        t0 = self.now()
        self.last_seen: dict[str, float] = {d: t0 for d in self.devices}
        self.status: dict[str, str] = {d: "unknown" for d in self.devices}
        self.last_alert: dict[tuple[str, str], float] = {}
        self.last_src_ts: dict[tuple[str, str], datetime] = {}
        self.stats = {"stored": 0, "rejected": 0, "duplicate": 0}

    # -- public API ---------------------------------------------------------
    def process(self, topic: str, payload: bytes) -> tuple[str, str]:
        """Handle one raw MQTT message. Returns (outcome, detail)."""
        with self.lock:
            try:
                rec = validate_message(topic, payload, self.cfg)
            except ValidationError as exc:
                self._reject(topic, payload, str(exc))
                return "rejected", str(exc)
            try:
                self.conn.execute(
                    "INSERT INTO received_readings (event_id, device_id, timestamp, source_timestamp, metric,"
                    " value, unit, topic, received_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (rec["event_id"], rec["device_id"], rec["timestamp"], rec["source_timestamp"], rec["metric"],
                     rec["value"], rec["unit"], rec["topic"], utc_now_iso()))
                self.conn.commit()
            except sqlite3.IntegrityError:
                self.stats["duplicate"] += 1
                self._reject(topic, payload, "duplicate event_id", counted=False)
                return "duplicate", rec["event_id"]
            self.stats["stored"] += 1
            self._mark_alive(rec["device_id"])
            self._detect_gap(rec)
            self._apply_rules(rec)
            return "stored", rec["event_id"]

    def check_devices(self) -> list[str]:
        """No-data watchdog. Returns the devices that just went offline."""
        timeout = self.cfg["ingest"]["no_data_timeout_s"]
        now, went_offline = self.now(), []
        with self.lock:
            for dev in self.devices:
                silent = now - self.last_seen[dev]
                if silent > timeout and self.status[dev] != "offline":
                    self.status[dev] = "offline"
                    went_offline.append(dev)
                    self._set_status(dev, "offline")
                    msg = f"{dev}: no reading received for {silent:.0f}s (limit {timeout}s)"
                    self._insert_alert(dev, None, "no_data", "critical", msg, silent, timeout, None)
                    log_event(self.conn, self.log, "subscriber", "WARNING", f"device offline - {msg}")
        return went_offline

    def reset_grace(self) -> None:
        """After a broker reconnect give every device a fresh grace period (no false 'no_data')."""
        with self.lock:
            t = self.now()
            for dev in self.devices:
                self.last_seen[dev] = t

    # -- internals ----------------------------------------------------------
    def _reject(self, topic: str, payload: bytes, reason: str, counted: bool = True) -> None:
        if counted:
            self.stats["rejected"] += 1
        text = payload.decode("utf-8", errors="replace")[:500]
        self.conn.execute("INSERT INTO rejected_messages (received_at, topic, reason, payload) VALUES (?,?,?,?)",
                          (utc_now_iso(), topic[:200], reason, text))
        self.conn.commit()
        self.log.warning("rejected message on %s: %s", topic[:80], reason)

    def _set_status(self, dev: str, status: str) -> None:
        iso_seen = to_iso(datetime.fromtimestamp(self.last_seen[dev], timezone.utc))
        self.conn.execute(
            "INSERT INTO device_status (device_id, status, last_seen, updated_at) VALUES (?,?,?,?) "
            "ON CONFLICT(device_id) DO UPDATE SET status=excluded.status, last_seen=excluded.last_seen,"
            " updated_at=excluded.updated_at", (dev, status, iso_seen, utc_now_iso()))
        self.conn.commit()

    def _mark_alive(self, dev: str) -> None:
        if dev not in self.last_seen:  # a device we did not know about is still tracked
            self.devices.append(dev)
            self.status[dev] = "unknown"
        self.last_seen[dev] = self.now()
        previous = self.status[dev]
        self.status[dev] = "online"
        if previous != "online":
            self._set_status(dev, "online")
            if previous == "offline":
                log_event(self.conn, self.log, "subscriber", "INFO", f"device recovered - {dev} is sending again")
        else:
            self._set_status(dev, "online")

    def _detect_gap(self, rec: dict) -> None:
        """Missing-measurement detection based on the dataset's own sampling period."""
        key = (rec["device_id"], rec["metric"])
        stamp = parse_ts(rec["source_timestamp"] or rec["timestamp"])
        prev = self.last_src_ts.get(key)
        self.last_src_ts[key] = stamp
        if prev is None:
            return
        period = self.cfg["dataset"]["tick_seconds"]
        delta = (stamp - prev).total_seconds()
        if delta > period * self.cfg["ingest"]["gap_factor"]:
            missing = int(round(delta / period)) - 1
            log_event(self.conn, self.log, "subscriber", "WARNING",
                      f"missing measurements - {key[0]}/{key[1]}: ~{missing} samples absent ({delta:.0f}s gap)")

    def _apply_rules(self, rec: dict) -> None:
        cooldown = self.cfg["ingest"]["alert_cooldown_s"]
        now = self.now()
        for rule in evaluate_rules(self.cfg["rules"], rec):
            key = (rec["device_id"], rule["name"])
            if now - self.last_alert.get(key, -1e12) < cooldown:
                continue  # same alert raised recently - do not flood
            self.last_alert[key] = now
            msg = f"{rec['device_id']}: {rule['message']} ({rec['metric']}={rec['value']:g} {rule['operator']} {rule['threshold']:g})"
            self._insert_alert(rec["device_id"], rec["metric"], rule["name"], rule["severity"], msg,
                               rec["value"], rule["threshold"], rec["event_id"])
            log_event(self.conn, self.log, "subscriber", "WARNING", f"ALERT {rule['name']} - {msg}")

    def _insert_alert(self, dev, metric, rule, severity, message, value, threshold, event_id) -> None:
        self.conn.execute(
            "INSERT INTO alerts (created_at, device_id, metric, rule, severity, message, value, threshold, event_id)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (utc_now_iso(), dev, metric, rule, severity, message, value, threshold, event_id))
        self.conn.commit()
