import json

import pytest

import iotcore
from conftest import msg


def test_valid_message_is_normalised(cfg):
    topic, payload = msg(cfg)
    rec = iotcore.validate_message(topic, payload, cfg)
    assert rec["device_id"] == "gh01" and rec["value"] == 22.5 and rec["timestamp"].endswith("Z")


@pytest.mark.parametrize("field", iotcore.REQUIRED_FIELDS)
def test_missing_required_field_is_rejected(cfg, field):
    topic, payload = msg(cfg, **{field: "__drop__"})
    with pytest.raises(iotcore.ValidationError, match="missing field"):
        iotcore.validate_message(topic, payload, cfg)


@pytest.mark.parametrize("payload", [b"{not json", b"\xff\xfe", b"[1,2,3]", b'"text"', b""])
def test_malformed_payloads_are_rejected(cfg, payload):
    with pytest.raises(iotcore.ValidationError):
        iotcore.validate_message("iot/agri/gh01/temperature", payload, cfg)


@pytest.mark.parametrize("value", ["hot", True, [1], {"a": 1}])
def test_value_must_be_a_number(cfg, value):
    topic, payload = msg(cfg, value=value)
    with pytest.raises(iotcore.ValidationError, match="number"):
        iotcore.validate_message(topic, payload, cfg)


def test_null_value_is_a_missing_measurement(cfg):
    topic, payload = msg(cfg, value=None)
    with pytest.raises(iotcore.ValidationError, match="missing measurement"):
        iotcore.validate_message(topic, payload, cfg)


@pytest.mark.parametrize("value", [999.0, -100, 80.1])
def test_out_of_range_temperature_is_rejected(cfg, value):
    topic, payload = msg(cfg, value=value)
    with pytest.raises(iotcore.ValidationError, match="out of plausible range"):
        iotcore.validate_message(topic, payload, cfg)


def test_nan_is_rejected(cfg):
    topic, _ = msg(cfg)
    payload = b'{"event_id":"a","device_id":"gh01","timestamp":"2026-06-01T06:00:00Z","metric":"temperature","value":NaN,"unit":"C"}'
    with pytest.raises(iotcore.ValidationError):
        iotcore.validate_message(topic, payload, cfg)


def test_unit_mismatch_and_unknown_metric(cfg):
    topic, payload = msg(cfg, unit="F")
    with pytest.raises(iotcore.ValidationError, match="unit mismatch"):
        iotcore.validate_message(topic, payload, cfg)
    topic, payload = msg(cfg, metric="temperature")
    bad = json.loads(payload)
    bad["metric"], bad["unit"] = "radiation", "W"
    with pytest.raises(iotcore.ValidationError, match="unknown metric"):
        iotcore.validate_message("iot/agri/gh01/radiation", json.dumps(bad).encode(), cfg)


def test_topic_must_match_payload(cfg):
    topic, payload = msg(cfg, device="gh01")
    with pytest.raises(iotcore.ValidationError, match="topic does not match"):
        iotcore.validate_message("iot/agri/gh02/temperature", payload, cfg)
    with pytest.raises(iotcore.ValidationError, match="unexpected topic"):
        iotcore.validate_message("other/gh01/temperature", payload, cfg)


@pytest.mark.parametrize("bad", ["gh 01", "GH01", "../x", "a" * 40, ""])
def test_device_id_is_restricted(cfg, bad):
    topic, payload = msg(cfg, device_id=bad)
    with pytest.raises(iotcore.ValidationError):
        iotcore.validate_message(topic, payload, cfg)


def test_bad_timestamp_and_oversized_payload(cfg):
    topic, payload = msg(cfg, timestamp="yesterday")
    with pytest.raises(iotcore.ValidationError, match="timestamp"):
        iotcore.validate_message(topic, payload, cfg)
    with pytest.raises(iotcore.ValidationError, match="too large"):
        iotcore.validate_message(topic, b"x" * 5000, cfg)


def test_rules_engine(cfg):
    hot = {"metric": "temperature", "value": 36.0}
    ok = {"metric": "temperature", "value": 35.0}
    dry = {"metric": "soil_moisture", "value": 19.9}
    assert [r["name"] for r in iotcore.evaluate_rules(cfg["rules"], hot)] == ["high_temperature"]
    assert iotcore.evaluate_rules(cfg["rules"], ok) == []
    assert [r["name"] for r in iotcore.evaluate_rules(cfg["rules"], dry)] == ["low_soil_moisture"]
