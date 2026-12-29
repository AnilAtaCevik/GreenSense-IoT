# GreenSense – Smart Greenhouse Monitoring with Simulated Sensor Streams

Fundamentals of the Internet of Things – Semester Group Project
Local IoT system: **SQLite → Python simulator → Mosquitto (MQTT) → Python subscriber → SQLite → Streamlit dashboard + alerts**

## 1. Team

| Member | Student no. | Main responsibilities |
|---|---|---|
| _Anıl Ata Çevik_ | _230446031_ | _simulator, dataset generator, tests_ |
| _Mehmet Efe Binicioğlu_ | _230446046_ | _subscriber, validation, alert rules_ |
| _Mehmet Berdan Gencer_ | _230446048_ | _dashboard, charts, documentation_ |

## 2. Use case

| Item | Definition |
|---|---|
| Domain | Smart agriculture (greenhouse monitoring) |
| Users | A greenhouse operator who must react to heat, drought and silent sensor nodes |
| Simulated devices | 4 greenhouse nodes: `gh01`, `gh02`, `gh03`, `gh04` |
| Variables | `temperature` (°C), `humidity` (%), `soil_moisture` (%) |
| Update frequency | One message every 1 s (configurable 0.05 – 5 s, plus a speed factor) – every node reports 3 variables per simulated minute |
| Expected behaviour | Readings appear on the dashboard within ~2 s; threshold violations and silent devices raise recorded alerts; bad data is rejected and logged; the pipeline survives broker / consumer restarts |

## 3. Architecture

![architecture](docs/architecture.png)

| Component | File | Role |
|---|---|---|
| Source data | `source_readings` table | Original dataset (never modified by the subscriber) |
| Simulator | `simulator.py` | Reads rows in timestamp order, publishes JSON at a configurable interval, controllable |
| Message transport | Eclipse Mosquitto | Local MQTT broker, authentication + ACL, localhost only |
| Subscriber / validator | `subscriber.py`, `iotcore.py` | Independent consumer: validates, de-duplicates, stores, evaluates rules, watches for silent devices |
| Measurements DB | `received_readings` + helper tables | Ingested history; the dashboard reads **only** these tables |
| Dashboard | `dashboard.py` | Live values, device status, 4 charts, alert history, rejected messages, event log |
| Alert component | rules in `config/config.json` | Threshold rules + no-data rule, stored in `alerts` |

### Data origin
100 % **synthetic**, produced by `generate_data.py` with a fixed seed (`dataset.seed`), so everyone gets the same 690 records
(4 devices × 3 variables × 60 simulated minutes, minus a deliberate 10-minute outage of `gh03`). No external or personal data.
A copy is in `data/sample_source_readings.csv`.

Scripted situations: `gh02` heat event (>35 °C), `gh04` dry soil (<20 %), `gh03` silent for 10 minutes,
one `NULL` humidity value (`gh01`), one temperature spike of 999 °C (`gh01`, sensor fault).

### Replay clock
`timestamp` = moment of publication (so the dashboard behaves like live data); the original dataset time is carried in `source_timestamp`.

### MQTT topics and sample message
Topic: `iot/agri/<device_id>/<metric>` e.g. `iot/agri/gh02/temperature` (control: `iot/control/simulator`)

```json
{
  "event_id": "gh02-temperature-0009",
  "device_id": "gh02",
  "timestamp": "2026-12-25T23:18:07.958Z",
  "source_timestamp": "2026-06-01T06:09:00.000Z",
  "metric": "temperature",
  "value": 37.68,
  "unit": "C"
}
```

### Database schema (`sql/schema.sql`)

| Table | Purpose | Key columns |
|---|---|---|
| `source_readings` | dataset to replay | `event_id` PK, `device_id`, `timestamp`, `metric`, `value` (NULL allowed), `unit` |
| `received_readings` | validated, ingested events | `event_id` **UNIQUE**, `device_id`, `timestamp`, `source_timestamp`, `metric`, `value`, `unit`, `topic`, `received_at` |
| `rejected_messages` | refused messages | `received_at`, `topic`, `reason`, `payload` |
| `alerts` | alert history | `created_at`, `device_id`, `metric`, `rule`, `severity`, `message`, `value`, `threshold`, `event_id` |
| `device_status` | liveness | `device_id` PK, `status` (online/offline), `last_seen` |
| `system_events` | important events (mirrors `logs/events.log`) | `ts`, `component`, `level`, `message` |

Input and received readings are distinguishable: different tables, `received_at`, `topic`, and the extra `source_timestamp`.

## 4. Requirement coverage

| # | Requirement (guidelines §3) | Where |
|---|---|---|
| 1 | ≥3 devices, ≥2 variables, timestamps, documented origin | `generate_data.py` (4 devices, 3 variables) |
| 2 | Database-backed replay at configurable interval | `simulator.py` (`--interval`, `--speed`, pause/resume/restart) |
| 3 | MQTT pub/sub with local broker | Mosquitto, `iot/agri/<device>/<metric>` |
| 4 | Separate consumer validates and persists | `subscriber.py` → `received_readings` |
| 5 | Dashboard, ≥2 visualisations, live refresh | `dashboard.py` (trend, latest bar, alerts chart, rejected chart; refresh every 2 s) |
| 6 | ≥2 configurable rules + recorded alerts | `rules` in `config.json` (3 threshold rules) + `no_data` rule |
| 7 | Reliability: malformed / duplicate / missing / interruptions | see §7 |
| 8 | Security + traceability | see §8 |

## 5. Installation

Requirements: Python 3.10+ and Eclipse Mosquitto.

```bash
# 1. project folder + virtual environment
python -m venv .venv
.venv\Scripts\activate          # Windows        (Linux/macOS: source .venv/bin/activate)
pip install -r requirements.txt

# 2. Mosquitto
#   Windows: installer from https://mosquitto.org/download/  (default: C:\Program Files\mosquitto)
#   Ubuntu : sudo apt install mosquitto mosquitto-clients   (then: sudo systemctl disable --now mosquitto)
#   macOS  : brew install mosquitto
#   Make sure `mosquitto` and `mosquitto_passwd` are on PATH (Windows: add the install folder to PATH).

# 3. database initialisation + dataset (re-runnable)
python generate_data.py --reset --export-csv data/sample_source_readings.csv

# 4. controlled broker configuration (passwords, ACL, localhost listener) - once
python setup_broker.py
```

## 6. Running (order matters)

Use **four terminals** (virtual environment activated in each), from the project folder:

```bash
mosquitto -c config/mosquitto.local.conf -v     # 1. broker
python subscriber.py                            # 2. consumer
streamlit run dashboard.py                      # 3. dashboard  (http://localhost:8501)
python simulator.py --interval 1                # 4. simulator  (optionally: --speed 4, --inject-faults, --loop)
```

Or use `scripts/start_all.bat` (Windows) / `scripts/start_all.sh` (Linux/macOS).
Pause / resume / restart / speed are available from the dashboard sidebar or:
`mosquitto_pub -h 127.0.0.1 -u dashboard -P <password from .env> -t iot/control/simulator -m pause`

**What to show in the demo** (about 70 s at `--interval 1 --speed 1`; use `--speed 4` for a shorter run):
1. messages being emitted (simulator console) and received (subscriber console), rows growing in `received_readings`;
2. `gh02` heat event → red `high_temperature` alert; `gh04` dry soil → `low_soil_moisture` alert;
3. `gh03` goes silent → 🔴 OFFLINE + `no_data` alert, later recovers;
4. `--inject-faults`: duplicates / garbage / wrong types appear under *Rejected messages*;
5. kill the broker (Ctrl+C) for ~10 s and start it again → both clients reconnect and the stream continues.

### Configuration (`config/config.json`)
Thresholds and operators (`>`, `>=`, `<`, `<=`) of every rule, `no_data_timeout_s`, `alert_cooldown_s`, plausible value ranges, replay interval/speed, topics, DB path.
Environment: `IOT_CONFIG=<path>` selects another config file. Passwords only come from `.env` / environment variables.

## 7. Reliability and failure behaviour

| Situation | Behaviour | Evidence |
|---|---|---|
| Malformed JSON, wrong types, missing fields, unknown metric, unit mismatch, out-of-range value, `null` value | Rejected, stored in `rejected_messages` with reason, logged; pipeline continues | scenario 1, `tests/test_validation.py` |
| Duplicate message (`event_id`) | Refused by `UNIQUE(event_id)`; counted and logged | scenario 1 (6 duplicates), scenario 2 (1 redelivery) |
| Missing measurements | Gap detection on `source_timestamp` logs "missing measurements – N samples absent"; a silent device additionally raises `no_data` | scenario 1 |
| **Broker down** | Simulator logs "broker unavailable", pauses and continues after reconnect (QoS 1, no row skipped). Subscriber reconnects automatically (1–15 s back-off) and re-subscribes; the no-data watchdog is suspended while disconnected and re-armed with a fresh grace period (no false alarms) | scenario 2 |
| **Subscriber down** | Fixed client id + `clean_session=False` + QoS 1 → the broker queues messages (up to `max_queued_messages`); they are delivered after restart (`session_present=True`) | scenario 3 |
| Alert flooding | Per device+rule cool-down (`alert_cooldown_s`) | `tests/test_ingest.py` |

QoS 1 is *at-least-once*: after reconnects the same message may arrive twice – the unique `event_id` makes ingestion idempotent.
Known limit: if the broker process is **killed hard** (SIGKILL / power loss) messages that it had acknowledged but not yet persisted can be lost; `autosave_interval 5` keeps that window small.

## 8. Security and traceability

* Broker listens on **127.0.0.1 only**, `allow_anonymous false`, passwords in a hashed `mosquitto_passwd` file, per-role **ACL** (least privilege: the simulator may only publish readings, the subscriber only read them, only the dashboard may publish control commands), `max_packet_size` 4096.
* Credentials are generated randomly into `.env` (git-ignored, **excluded from the ZIP**); no secrets in source or config files.
* Every message is validated: size, JSON, required fields, types, regex for `device_id` / `event_id`, metric whitelist, unit, numeric range, ISO-8601 timestamp, and **topic ↔ payload consistency** (a client cannot spoof another device). Control commands are a whitelist; unknown commands are ignored.
* All SQL uses bound parameters (no string-built queries from message data).
* Logs: `logs/events.log` (rotating) and `system_events` table – connects/disconnects, alerts, rejected messages, gaps, device offline/recovery, control commands.

## 9. Tests and evidence

```bash
python -m pytest -q                      # 44 unit/integration tests (integration test needs mosquitto on PATH)
python scripts/run_scenarios.py          # 3 real scenarios against a temporary broker (~3 min) -> results/test_evidence.json
python scripts/capture_screenshots.py    # real dashboard screenshots -> docs/screenshots/ (needs playwright + chromium)
```

| Scenario | Result (measured run) |
|---|---|
| 1. Normal stream + alerts + invalid input (`--inject-faults`) | 690 rows replayed → **688 stored** (the NULL value and the 999 °C spike were rejected); 27 injected faults all rejected (6 duplicates, 6 garbage JSON, 5 wrong type, 5 unknown metric, 5 missing field); alerts: `high_temperature` gh02 ×2, `low_soil_moisture` gh04 ×6, `no_data` gh03 ×1 |
| 2. Communication interruption (broker killed 10 s into the stream, restarted after 8 s) | **688 stored**, 0 lost, 1 redelivered duplicate refused; no false `no_data` alerts |
| 3. Consumer interruption (subscriber killed, restarted after 8 s) | **688 stored**, 0 lost (backlog delivered, `session_present=True`) |

Raw logs: `results/scenario_logs/`, `results/pytest_output.txt`. Screenshots: `docs/screenshots/`.

## 10. Limitations of the simulation
Replayed data do not reproduce hardware effects (sensor drift, calibration error, noise from real electronics), real network jitter / packet loss, device power or radio constraints, or physical sensing conditions. Message timing is controlled by the simulator, so latency figures are not representative of a real deployment. Authentication is password-based without TLS because everything runs on localhost; a real deployment would add TLS and per-device credentials. SQLite is single-node and sufficient for this scale only.

## 11. Troubleshooting

| Problem | Fix |
|---|---|
| `mosquitto_passwd not found` | Add the Mosquitto install folder to PATH, or edit `WINDOWS_DIRS` in `setup_broker.py` |
| `Address already in use` (port 1883) | The Mosquitto system service is running: stop it, or change `mqtt.port` in `config.json` and re-run `setup_broker.py` |
| Clients log "broker refused the connection" | Wrong / missing passwords: delete `.env`, run `setup_broker.py` again, restart all components |
| Dashboard shows "Waiting for data" | Start order: broker → subscriber → dashboard → simulator; check `logs/events.log` |
| All devices show OFFLINE at start | The simulator was started more than `no_data_timeout_s` after the subscriber – start it sooner or raise the timeout |
| Control buttons say "could not reach broker" | `.env` missing the dashboard password, or broker not running |
| `database is locked` | Close other programs that hold `data/iot.db`; WAL mode normally avoids this |

## 12. Credits, AI disclosure and academic integrity
Libraries: paho-mqtt, Streamlit, Plotly, pandas, pytest, Eclipse Mosquitto (all open source). The implementation was developed with AI assistance.
