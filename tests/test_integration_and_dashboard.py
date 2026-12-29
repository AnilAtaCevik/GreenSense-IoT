"""Integration test with a real temporary Mosquitto broker + smoke test of the Streamlit app."""
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

import iotcore

ROOT = iotcore.ROOT
PORT = 18884


@pytest.mark.skipif(not shutil.which("mosquitto"), reason="mosquitto is not installed")
def test_end_to_end_with_real_broker(tmp_path):
    cfg = iotcore.load_config()
    cfg["mqtt"]["port"] = PORT
    cfg["database"]["path"] = str(tmp_path / "e2e.db")
    cfg["logging"]["file"] = str(tmp_path / "e2e.log")
    cfg["dataset"]["ticks"] = 12
    cfg["simulator"]["interval_s"] = 0.01
    cfg_file = tmp_path / "cfg.json"
    cfg_file.write_text(__import__("json").dumps(cfg))
    conf = tmp_path / "m.conf"
    conf.write_text(f"listener {PORT} 127.0.0.1\nallow_anonymous true\n" +
                    ("user root\n" if hasattr(os, "geteuid") and os.geteuid() == 0 else ""))
    env = dict(os.environ, IOT_CONFIG=str(cfg_file))
    env = {k: v for k, v in env.items() if not (k.startswith("IOT_") and k.endswith("_PASSWORD"))}
    broker = subprocess.Popen(["mosquitto", "-c", str(conf)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    sub = None
    try:
        time.sleep(1.5)
        subprocess.run([sys.executable, "generate_data.py", "--reset"], cwd=ROOT, env=env, check=True,
                       capture_output=True)
        sub = subprocess.Popen([sys.executable, "subscriber.py"], cwd=ROOT, env=env,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(2)
        subprocess.run([sys.executable, "simulator.py"], cwd=ROOT, env=env, check=True, capture_output=True,
                       timeout=60)
        time.sleep(1.5)
        db = sqlite3.connect(tmp_path / "e2e.db")
        sent = db.execute("SELECT COUNT(*) FROM source_readings WHERE value IS NOT NULL").fetchone()[0]
        got = db.execute("SELECT COUNT(*) FROM received_readings").fetchone()[0]
        assert got == sent and got > 0
        assert db.execute("SELECT COUNT(*) FROM received_readings WHERE received_at IS NOT NULL").fetchone()[0] == got
    finally:
        if sub:
            sub.terminate()
        broker.terminate()


def test_dashboard_script_runs_without_errors():
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(str(ROOT / "dashboard.py"), default_timeout=30).run()
    assert not at.exception, at.exception
