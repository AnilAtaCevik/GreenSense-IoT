import iotcore
from conftest import msg


def make(conn, cfg, clock):
    return iotcore.Ingestor(conn, cfg, now_fn=clock)


def count(conn, table, where="1=1"):
    return conn.execute(f"SELECT COUNT(*) FROM {table} WHERE {where}").fetchone()[0]


def test_valid_message_is_stored_and_device_goes_online(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    assert ing.process(*msg(cfg))[0] == "stored"
    row = conn.execute("SELECT * FROM received_readings").fetchone()
    assert row["event_id"] == "gh01-temperature-0001" and row["received_at"]
    assert conn.execute("SELECT status FROM device_status WHERE device_id='gh01'").fetchone()[0] == "online"


def test_duplicate_is_refused_and_logged(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    ing.process(*msg(cfg))
    assert ing.process(*msg(cfg))[0] == "duplicate"
    assert count(conn, "received_readings") == 1
    assert count(conn, "rejected_messages", "reason LIKE 'duplicate%'") == 1


def test_invalid_messages_are_stored_in_rejected_table(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    assert ing.process("iot/agri/gh01/temperature", b"{garbage")[0] == "rejected"
    assert ing.process(*msg(cfg, value=None))[0] == "rejected"
    assert count(conn, "received_readings") == 0
    assert count(conn, "rejected_messages") == 2
    assert ing.stats["rejected"] == 2


def test_threshold_alert_and_cooldown(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    ing.process(*msg(cfg, device="gh02", value=38.0, event_id="e1"))
    clock.t += 5
    ing.process(*msg(cfg, device="gh02", value=39.0, event_id="e2"))   # within cooldown -> no 2nd alert
    assert count(conn, "alerts", "rule='high_temperature'") == 1
    clock.t += 40
    ing.process(*msg(cfg, device="gh02", value=39.5, event_id="e3"))   # cooldown over -> alert again
    assert count(conn, "alerts", "rule='high_temperature'") == 2
    ing.process(*msg(cfg, device="gh03", value=20.0, event_id="e4"))   # normal value -> no alert
    assert count(conn, "alerts", "device_id='gh03'") == 0


def test_alert_is_recorded_with_context(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    ing.process(*msg(cfg, device="gh04", metric="soil_moisture", value=12.0, event_id="s1"))
    a = conn.execute("SELECT * FROM alerts").fetchone()
    assert (a["device_id"], a["rule"], a["severity"], a["threshold"], a["event_id"]) == \
        ("gh04", "low_soil_moisture", "warning", 20.0, "s1")


def test_no_data_alert_and_recovery(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    ing.process(*msg(cfg, device="gh01", event_id="a"))
    clock.t += 11                                     # > no_data_timeout_s (10)
    offline = ing.check_devices()
    assert "gh01" in offline
    assert count(conn, "alerts", "rule='no_data' AND device_id='gh01'") == 1
    ing.check_devices()                                # must not re-alert
    assert count(conn, "alerts", "rule='no_data' AND device_id='gh01'") == 1
    ing.process(*msg(cfg, device="gh01", event_id="b"))
    assert conn.execute("SELECT status FROM device_status WHERE device_id='gh01'").fetchone()[0] == "online"
    assert count(conn, "system_events", "message LIKE 'device recovered%'") == 1


def test_reset_grace_prevents_false_no_data_after_reconnect(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    clock.t += 60                                      # broker was down for a minute
    ing.reset_grace()
    assert ing.check_devices() == []


def test_gap_detection_reports_missing_samples(conn, cfg, clock):
    ing = make(conn, cfg, clock)
    ing.process(*msg(cfg, event_id="g1", source_timestamp="2026-06-01T06:00:00Z"))
    ing.process(*msg(cfg, event_id="g2", source_timestamp="2026-06-01T06:01:00Z"))   # normal
    assert count(conn, "system_events", "message LIKE 'missing measurements%'") == 0
    ing.process(*msg(cfg, event_id="g3", source_timestamp="2026-06-01T06:05:00Z"))   # 4 min gap
    row = conn.execute("SELECT message FROM system_events WHERE message LIKE 'missing measurements%'").fetchone()
    assert "~3 samples" in row[0]
