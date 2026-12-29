import json
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import iotcore  # noqa: E402


@pytest.fixture()
def cfg():
    c = iotcore.load_config()
    c["ingest"]["no_data_timeout_s"] = 10
    c["ingest"]["alert_cooldown_s"] = 30
    return c


@pytest.fixture()
def conn():
    c = sqlite3.connect(":memory:", check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.executescript((iotcore.ROOT / "sql" / "schema.sql").read_text(encoding="utf-8"))
    yield c
    c.close()


class Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


@pytest.fixture()
def clock():
    return Clock()


def msg(cfg, device="gh01", metric="temperature", value=22.5, event_id=None, **over):
    body = {"event_id": event_id or f"{device}-{metric}-0001", "device_id": device,
            "timestamp": "2026-06-01T06:00:00.000Z", "source_timestamp": "2026-06-01T06:00:00.000Z",
            "metric": metric, "value": value, "unit": cfg["metrics"].get(metric, {"unit": "?"})["unit"]}
    body.update(over)
    topic = over.pop("_topic", None) or f"{cfg['mqtt']['base_topic']}/{device}/{metric}"
    return topic, json.dumps({k: v for k, v in body.items() if v != "__drop__"}).encode()
