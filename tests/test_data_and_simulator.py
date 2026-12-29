import json

import generate_data
import iotcore
from simulator import Simulator


def test_dataset_meets_requirements(cfg):
    rows = generate_data.generate(cfg)
    assert len({r["device_id"] for r in rows}) >= 3
    assert len({r["metric"] for r in rows}) >= 2
    assert all(r["timestamp"] for r in rows)
    assert any(r["value"] is None for r in rows)                                   # missing value
    assert any(r["value"] == 999.0 for r in rows)                                  # anomaly
    assert any(r["metric"] == "temperature" and r["value"] and r["value"] > 35 and r["value"] < 80 for r in rows)
    assert any(r["metric"] == "soil_moisture" and r["value"] is not None and r["value"] < 20 for r in rows)
    assert generate_data.generate(cfg) == rows                                    # reproducible (seeded)
    assert len({r["event_id"] for r in rows}) == len(rows)


def test_replay_is_ordered_and_interval_is_applied(cfg, conn):
    rows = generate_data.generate(cfg)[:40]
    conn.executemany("INSERT INTO source_readings VALUES (:event_id,:device_id,:timestamp,:metric,:value,:unit)", rows)
    sent, sleeps = [], []
    sim = Simulator(cfg, conn, lambda t, p: sent.append((t, json.loads(p))), iotcore.setup_logging(cfg, "t1"),
                    sleep=sleeps.append)
    sim.interval, sim.speed = 2.0, 4.0
    assert sim.run() == 40
    stamps = [m["source_timestamp"] for _, m in sent]
    assert stamps == sorted(stamps)
    assert all(t == f"iot/agri/{m['device_id']}/{m['metric']}" for t, m in sent)
    assert sleeps.count(0.5) == 40                                                # 2.0 s / speed 4
    assert {"event_id", "device_id", "timestamp", "metric", "value", "unit"} <= set(sent[0][1])


def test_controls_pause_stop_restart_and_fault_injection(cfg, conn):
    rows = generate_data.generate(cfg)[:30]
    conn.executemany("INSERT INTO source_readings VALUES (:event_id,:device_id,:timestamp,:metric,:value,:unit)", rows)
    sent = []
    log = iotcore.setup_logging(cfg, "t2")
    sim = Simulator(cfg, conn, lambda t, p: sent.append((t, p)), log, sleep=lambda s: None, inject_faults=True)
    sim.handle_control("speed:2")
    assert sim.speed == 2.0
    sim.handle_control("speed:abc")
    assert sim.speed == 2.0
    sim.handle_control("rm -rf /")                                                # unknown commands are ignored
    n = sim.run()
    assert n == 30 and len(sent) == 30 + 30 // cfg["simulator"]["fault_every"]   # + injected faults
    sim2 = Simulator(cfg, conn, lambda t, p: None, log, sleep=lambda s: None)
    sim2.handle_control("stop")
    assert sim2.run() == 0


def test_null_values_are_published_as_json_null(cfg, conn):
    conn.execute("INSERT INTO source_readings VALUES ('x1','gh01','2026-06-01T06:00:00.000Z','humidity',NULL,'%')")
    sent = []
    Simulator(cfg, conn, lambda t, p: sent.append(json.loads(p)), iotcore.setup_logging(cfg, "t3"),
              sleep=lambda s: None).run()
    assert sent[0]["value"] is None
