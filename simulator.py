"""Sensor simulator: replays ``source_readings`` from SQLite onto MQTT, one message per interval.

The simulator reads rows in timestamp order and publishes each as JSON on
``<base_topic>/<device_id>/<metric>`` (e.g. iot/agri/gh02/temperature).

Replay clock: ``timestamp`` is the moment of publishing (so the dashboard behaves like live data),
the dataset's original time is kept in ``source_timestamp``.

Controls
  * CLI : --interval SECONDS, --speed FACTOR, --loop, --start-from N, --inject-faults
  * MQTT: publish  pause | resume | stop | restart | speed:<factor>  to the control topic
          (the dashboard sidebar does exactly this; only the 'dashboard' user may publish there)
"""
from __future__ import annotations

import argparse
import json
import signal
import threading
import time
from typing import Callable, Optional

import iotcore

FAULT_KINDS = ("duplicate", "garbage", "wrong_type", "unknown_metric", "missing_field")


class Simulator:
    def __init__(self, cfg: dict, conn, publish: Callable[[str, bytes], None], logger,
                 sleep: Callable[[float], None] = time.sleep,
                 wait_connected: Callable[[], None] = lambda: None,
                 inject_faults: bool = False):
        self.cfg, self.conn, self.publish, self.log = cfg, conn, publish, logger
        self.sleep, self.wait_connected, self.inject_faults = sleep, wait_connected, inject_faults
        self.interval = cfg["simulator"]["interval_s"]
        self.speed = cfg["simulator"]["speed"]
        self.paused = threading.Event()
        self.stopped = threading.Event()
        self.restart = threading.Event()
        self.sent = 0
        self._fault_i = 0
        self._last: Optional[tuple[str, bytes]] = None

    # ------------------------------------------------------------------ data
    def load_rows(self) -> list:
        return self.conn.execute(
            "SELECT event_id, device_id, timestamp, metric, value, unit FROM source_readings "
            "ORDER BY timestamp, device_id, metric").fetchall()

    def build_payload(self, row, cycle: int = 0) -> tuple[str, bytes]:
        event_id = row["event_id"] if cycle == 0 else f"{row['event_id']}-c{cycle}"
        body = {"event_id": event_id, "device_id": row["device_id"], "timestamp": iotcore.utc_now_iso(),
                "source_timestamp": row["timestamp"], "metric": row["metric"], "value": row["value"],
                "unit": row["unit"]}
        return iotcore.topic_for(self.cfg, row["device_id"], row["metric"]), json.dumps(body).encode()

    # --------------------------------------------------------------- controls
    def handle_control(self, command: str) -> None:
        command = command.strip().lower()
        if command == "pause":
            self.paused.set()
        elif command == "resume":
            self.paused.clear()
        elif command == "stop":
            self.stopped.set()
        elif command == "restart":
            self.restart.set()
        elif command.startswith("speed:"):
            try:
                value = float(command.split(":", 1)[1])
                if 0.05 <= value <= 100:
                    self.speed = value
            except ValueError:
                self.log.warning("ignored bad speed command: %r", command)
                return
        else:
            self.log.warning("ignored unknown control command: %r", command[:40])
            return
        iotcore.log_event(self.conn, self.log, "simulator", "INFO", f"control command: {command} (speed={self.speed})")

    # -------------------------------------------------------------------- run
    def _inject_fault(self, base_topic: str, last: tuple[str, bytes]) -> None:
        kind = FAULT_KINDS[self._fault_i % len(FAULT_KINDS)]
        self._fault_i += 1
        topic, payload = last
        if kind == "duplicate":
            self.publish(topic, payload)
        elif kind == "garbage":
            self.publish(topic, b"{this is not json")
        else:
            body = json.loads(payload)
            if kind == "wrong_type":
                body["value"] = "hot"
            elif kind == "unknown_metric":
                body["metric"] = "radiation"
                body["unit"] = "W/m2"
                topic = f"{self.cfg['mqtt']['base_topic']}/{body['device_id']}/radiation"
            elif kind == "missing_field":
                del body["unit"]
            body["event_id"] += f"-fault{self._fault_i}"
            self.publish(topic, json.dumps(body).encode())
        iotcore.log_event(self.conn, self.log, "simulator", "INFO", f"fault injected: {kind}")

    def run(self, start_from: int = 0, loop: bool = False) -> int:
        rows = self.load_rows()
        if not rows:
            raise SystemExit("source_readings is empty - run: python generate_data.py")
        iotcore.log_event(self.conn, self.log, "simulator", "INFO",
                          f"replay started: {len(rows)} rows, interval={self.interval}s, speed={self.speed}")
        cycle, index = 0, start_from
        every = self.cfg["simulator"]["fault_every"]
        while not self.stopped.is_set():
            if self.restart.is_set():
                self.restart.clear()
                cycle, index = cycle + 1, 0  # new event_ids so the rows are not seen as duplicates
                iotcore.log_event(self.conn, self.log, "simulator", "INFO", "replay restarted from the first row")
            if index >= len(rows):
                if not loop:
                    break
                cycle, index = cycle + 1, 0
            while self.paused.is_set() and not self.stopped.is_set() and not self.restart.is_set():
                self.sleep(0.1)
            if self.stopped.is_set() or self.restart.is_set():
                continue
            self.wait_connected()
            topic, payload = self.build_payload(rows[index], cycle)
            self.publish(topic, payload)
            self._last = (topic, payload)
            self.sent += 1
            index += 1
            if self.inject_faults and every and self.sent % every == 0:
                self._inject_fault(self.cfg["mqtt"]["base_topic"], self._last)
            if self.sent % 20 == 0:
                self.log.info("progress: %d messages sent (row %d/%d)", self.sent, index, len(rows))
            self.sleep(self.interval / self.speed)
        iotcore.log_event(self.conn, self.log, "simulator", "INFO", f"replay finished: {self.sent} messages sent")
        return self.sent


# --------------------------------------------------------------------------- MQTT wiring
def main() -> None:
    import paho.mqtt.client as mqtt

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config")
    ap.add_argument("--interval", type=float, help="seconds between messages (default from config)")
    ap.add_argument("--speed", type=float, help="replay speed multiplier (2 = twice as fast)")
    ap.add_argument("--loop", action="store_true", help="start over when the dataset ends")
    ap.add_argument("--start-from", type=int, default=0, help="skip the first N rows")
    ap.add_argument("--inject-faults", action="store_true",
                    help="periodically publish duplicate/malformed messages (for the robustness demo)")
    args = ap.parse_args()

    iotcore.load_env()
    cfg = iotcore.load_config(args.config)
    if args.interval:
        cfg["simulator"]["interval_s"] = args.interval
    if args.speed:
        cfg["simulator"]["speed"] = args.speed
    log = iotcore.setup_logging(cfg, "simulator")
    conn = iotcore.connect(cfg["database"]["path"])
    iotcore.init_db(conn)

    connected = threading.Event()
    user, password = iotcore.mqtt_credentials("simulator")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="iot-simulator")
    if user:
        client.username_pw_set(user, password)
    client.reconnect_delay_set(1, 15)
    sim: Optional[Simulator] = None

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("broker refused the connection: %s", reason_code)
            return
        c.subscribe(cfg["mqtt"]["control_topic"], qos=1)
        connected.set()
        iotcore.log_event(conn, log, "simulator", "INFO", "connected to broker")

    def on_disconnect(c, userdata, flags, reason_code, properties):
        connected.clear()
        iotcore.log_event(conn, log, "simulator", "WARNING", f"disconnected from broker ({reason_code}) - will retry")

    def on_message(c, userdata, msg):
        if sim is not None:
            sim.handle_control(msg.payload.decode("utf-8", errors="replace"))

    client.on_connect, client.on_disconnect, client.on_message = on_connect, on_disconnect, on_message

    def publish(topic: str, payload: bytes) -> None:
        info = client.publish(topic, payload, qos=cfg["mqtt"]["qos"])
        try:
            info.wait_for_publish(timeout=5)
        except (RuntimeError, ValueError):
            pass

    def wait_connected() -> None:
        warned = False
        while not connected.wait(timeout=1.0):
            if sim is not None and sim.stopped.is_set():
                return
            if not warned:
                log.warning("broker unavailable - replay paused until the connection is back")
                warned = True

    client.connect_async(cfg["mqtt"]["host"], cfg["mqtt"]["port"], cfg["mqtt"]["keepalive"])
    client.loop_start()
    sim = Simulator(cfg, conn, publish, log, wait_connected=wait_connected, inject_faults=args.inject_faults)
    signal.signal(signal.SIGINT, lambda *_: sim.stopped.set())
    try:
        sim.run(start_from=args.start_from, loop=args.loop or cfg["simulator"]["loop"])
    finally:
        time.sleep(0.5)
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
