"""Independent consumer: MQTT -> validate -> SQLite (received_readings) -> rules/alerts.

Reliability design
  * fixed client id + clean_session=False + QoS 1: if this process is down the broker keeps the
    messages (persistent session) and delivers them after the restart;
  * automatic reconnect with back-off if the broker disappears (paho reconnect_delay_set);
  * duplicates are refused by the UNIQUE(event_id) constraint and logged;
  * malformed / out-of-range / missing values go to ``rejected_messages`` and are logged;
  * a watchdog raises a ``no_data`` alert when a device is silent; it is suspended while the
    broker connection is down and re-armed after reconnect (no false alarms).
"""
from __future__ import annotations

import argparse
import signal
import threading
import time

import iotcore


def main() -> None:
    import paho.mqtt.client as mqtt

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config")
    args = ap.parse_args()

    iotcore.load_env()
    cfg = iotcore.load_config(args.config)
    log = iotcore.setup_logging(cfg, "subscriber")
    conn = iotcore.connect(cfg["database"]["path"])
    iotcore.init_db(conn)
    ingestor = iotcore.Ingestor(conn, cfg, log)

    connected = threading.Event()
    stop = threading.Event()
    user, password = iotcore.mqtt_credentials("subscriber")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="iot-subscriber", clean_session=False)
    if user:
        client.username_pw_set(user, password)
    client.reconnect_delay_set(1, 15)
    pattern = f"{cfg['mqtt']['base_topic']}/+/+"

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            iotcore.log_event(conn, log, "subscriber", "ERROR", f"broker refused the connection: {reason_code}")
            return
        c.subscribe(pattern, qos=cfg["mqtt"]["qos"])
        ingestor.reset_grace()
        connected.set()
        iotcore.log_event(conn, log, "subscriber", "INFO",
                          f"connected to broker, subscribed to {pattern} (session_present={flags.session_present})")

    def on_disconnect(c, userdata, flags, reason_code, properties):
        connected.clear()
        iotcore.log_event(conn, log, "subscriber", "WARNING",
                          f"broker connection lost ({reason_code}) - reconnecting automatically")

    def on_message(c, userdata, msg):
        try:
            ingestor.process(msg.topic, msg.payload)
        except Exception:  # one bad message must never stop the consumer
            log.exception("unexpected error while processing a message")

    client.on_connect, client.on_disconnect, client.on_message = on_connect, on_disconnect, on_message

    def watchdog() -> None:
        while not stop.wait(1.0):
            if connected.is_set():  # while the broker is down silence is expected, not a device fault
                ingestor.check_devices()

    threading.Thread(target=watchdog, daemon=True, name="watchdog").start()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())

    client.connect_async(cfg["mqtt"]["host"], cfg["mqtt"]["port"], cfg["mqtt"]["keepalive"])
    client.loop_start()
    log.info("subscriber started - waiting for messages (Ctrl+C to stop)")
    try:
        while not stop.wait(5.0):
            s = ingestor.stats
            log.info("stats: stored=%d rejected=%d duplicates=%d", s["stored"], s["rejected"], s["duplicate"])
    finally:
        client.loop_stop()
        client.disconnect()
        iotcore.log_event(conn, log, "subscriber", "INFO", "subscriber stopped")


if __name__ == "__main__":
    main()
