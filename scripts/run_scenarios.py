"""Run the three required test scenarios against a REAL local Mosquitto broker and print evidence.

  1. normal stream + threshold alerts + invalid/duplicate messages (fault injection)
  2. communication interruption: the BROKER is killed mid-stream and restarted
  3. consumer interruption: the SUBSCRIBER is killed mid-stream and restarted

A temporary broker is started on port 18883 (localhost only, anonymous - test use only), a separate
database (data/scenarios.db) is used, and the timings are shortened. Needs `mosquitto` on PATH.

Usage: python scripts/run_scenarios.py            (takes about 3 minutes)
Output: console summary + results/test_evidence.json + results/scenario_logs/*.log
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import iotcore  # noqa: E402

PORT = 18883
PY = sys.executable
LOGS = ROOT / "results" / "scenario_logs"
procs: list[subprocess.Popen] = []


def make_config() -> Path:
    cfg = iotcore.load_config()
    cfg["mqtt"]["port"] = PORT
    cfg["database"]["path"] = "data/scenarios.db"
    cfg["logging"]["file"] = "logs/scenarios.log"
    cfg["ingest"]["no_data_timeout_s"] = 3
    cfg["ingest"]["alert_cooldown_s"] = 2
    path = Path(tempfile.gettempdir()) / "iot_scenarios_config.json"
    path.write_text(json.dumps(cfg), encoding="utf-8")
    return path


def env_for(cfg_path: Path) -> dict:
    env = dict(os.environ, IOT_CONFIG=str(cfg_path), PYTHONUNBUFFERED="1")
    for key in list(env):
        if key.endswith("_PASSWORD") and key.startswith("IOT_"):
            del env[key]  # the temporary test broker is anonymous
    return env


def start_broker(tag: str) -> subprocess.Popen:
    persist = Path(tempfile.gettempdir()) / "iot_scn_mosq"
    persist.mkdir(exist_ok=True)
    conf = Path(tempfile.gettempdir()) / "iot_scn_mosq.conf"
    lines = [f"listener {PORT} 127.0.0.1", "allow_anonymous true", "persistence true", "autosave_interval 2",
             f"persistence_location {persist.as_posix()}/"]
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        lines.append("user root")
    conf.write_text("\n".join(lines) + "\n")
    p = subprocess.Popen(["mosquitto", "-c", str(conf)], stdout=open(LOGS / f"broker_{tag}.log", "w"),
                         stderr=subprocess.STDOUT, start_new_session=True)
    procs.append(p)
    time.sleep(1.5)
    return p


def start(script: str, tag: str, env: dict, *args: str) -> subprocess.Popen:
    p = subprocess.Popen([PY, str(ROOT / script), *args], cwd=ROOT, env=env, start_new_session=True,
                         stdout=open(LOGS / f"{tag}.log", "w"), stderr=subprocess.STDOUT)
    procs.append(p)
    return p


def stop(p: subprocess.Popen, sig=signal.SIGINT) -> None:
    if p.poll() is None:
        p.send_signal(sig)
        try:
            p.wait(timeout=8)
        except subprocess.TimeoutExpired:
            p.kill()


def reset_db(env: dict) -> None:
    subprocess.run([PY, str(ROOT / "generate_data.py"), "--reset"], cwd=ROOT, env=env, check=True,
                   capture_output=True)
    shutil.rmtree(Path(tempfile.gettempdir()) / "iot_scn_mosq", ignore_errors=True)


def snapshot(label: str) -> dict:
    conn = sqlite3.connect(ROOT / "data" / "scenarios.db")
    one = lambda sql: conn.execute(sql).fetchone()[0]
    snap = {
        "scenario": label,
        "source_rows": one("SELECT COUNT(*) FROM source_readings"),
        "valid_source_rows": one("SELECT COUNT(*) FROM source_readings WHERE value IS NOT NULL AND value < 500"),
        "stored": one("SELECT COUNT(*) FROM received_readings"),
        "distinct_event_ids": one("SELECT COUNT(DISTINCT event_id) FROM received_readings"),
        "rejected_by_reason": dict(conn.execute(
            "SELECT CASE WHEN reason LIKE 'value out of%' THEN 'value out of range' ELSE reason END, COUNT(*) "
            "FROM rejected_messages GROUP BY 1").fetchall()),
        "alerts_by_rule_device": [list(r) for r in conn.execute(
            "SELECT rule, device_id, COUNT(*) FROM alerts GROUP BY 1,2 ORDER BY 1,2")],
        "connection_events": [r[0] for r in conn.execute(
            "SELECT component||': '||message FROM system_events WHERE message LIKE '%connect%' "
            "OR message LIKE '%broker%' ORDER BY id")][:12],
        "gap_events": [r[0] for r in conn.execute(
            "SELECT message FROM system_events WHERE message LIKE 'missing measurements%' ORDER BY id")],
    }
    conn.close()
    return snap


def main() -> None:
    if not shutil.which("mosquitto"):
        sys.exit("mosquitto not found on PATH")
    LOGS.mkdir(parents=True, exist_ok=True)
    cfg_path = make_config()
    env = env_for(cfg_path)
    evidence = []
    try:
        # ---------------------------------------------------- scenario 1: normal + alert + invalid input
        print("== Scenario 1: normal stream, threshold alerts, invalid/duplicate messages")
        reset_db(env)
        broker = start_broker("s1")
        sub = start("subscriber.py", "s1_subscriber", env)
        time.sleep(1.5)
        sim = start("simulator.py", "s1_simulator", env, "--interval", "0.04", "--inject-faults")
        sim.wait(timeout=180)
        time.sleep(1.5)  # let the last messages drain
        stop(sub); stop(broker, signal.SIGTERM)
        evidence.append(snapshot("1_normal_alert_invalid"))

        # ---------------------------------------------------- scenario 2: broker interruption
        print("== Scenario 2: broker killed during the stream, then restarted")
        reset_db(env)
        broker = start_broker("s2a")
        sub = start("subscriber.py", "s2_subscriber", env)
        time.sleep(1.5)
        sim = start("simulator.py", "s2_simulator", env, "--interval", "0.06")
        time.sleep(10)
        print("   killing broker ...")
        stop(broker, signal.SIGKILL)
        time.sleep(8)
        print("   restarting broker ...")
        broker = start_broker("s2b")
        sim.wait(timeout=240)
        time.sleep(1.5)
        stop(sub); stop(broker, signal.SIGTERM)
        evidence.append(snapshot("2_broker_interruption"))

        # ---------------------------------------------------- scenario 3: subscriber interruption
        print("== Scenario 3: subscriber killed during the stream, then restarted")
        reset_db(env)
        broker = start_broker("s3")
        sub = start("subscriber.py", "s3_subscriber_a", env)
        time.sleep(1.5)
        sim = start("simulator.py", "s3_simulator", env, "--interval", "0.06")
        time.sleep(10)
        print("   killing subscriber ...")
        stop(sub, signal.SIGKILL)
        time.sleep(8)
        print("   restarting subscriber ...")
        sub = start("subscriber.py", "s3_subscriber_b", env)
        sim.wait(timeout=240)
        time.sleep(1.5)
        stop(sub); stop(broker, signal.SIGTERM)
        evidence.append(snapshot("3_subscriber_interruption"))
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()

    out = ROOT / "results" / "test_evidence.json"
    out.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    for e in evidence:
        print(json.dumps({k: v for k, v in e.items() if k != "connection_events"}))
    print(f"\nEvidence written to {out}")


if __name__ == "__main__":
    main()
