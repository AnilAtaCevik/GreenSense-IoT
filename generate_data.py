"""Create the database and fill ``source_readings`` with a reproducible synthetic dataset.

Data origin: 100 % synthetic, generated here with a fixed random seed (config.json -> dataset.seed).
No external or personal data is used. Four greenhouse nodes (gh01..gh04) report three
variables (temperature, humidity, soil_moisture) once per simulated minute.

Scripted situations (so every test scenario can be demonstrated):
  * gh02 : temperature above 35 C        -> threshold alert (ticks 8-13)
  * gh04 : soil moisture below 20 %      -> irrigation alert (ticks ~18-50)
  * gh03 : silent for 10 ticks           -> missing measurements + no-data alert (ticks 25-34)
  * gh01 : one NULL humidity value       -> missing value (tick 5)
  * gh01 : one temperature spike of 999  -> anomalous sensor fault (tick 20)

Usage:  python generate_data.py [--reset] [--export-csv data/sample_source_readings.csv]
"""
from __future__ import annotations

import argparse
import csv
import math
import random
from datetime import datetime, timedelta, timezone

import iotcore

BASE = {  # per-device baselines: (temperature C, humidity %, soil moisture %)
    "gh01": (22.0, 62.0, 58.0),
    "gh02": (24.0, 58.0, 52.0),
    "gh03": (21.0, 66.0, 60.0),
    "gh04": (23.0, 60.0, 30.0),
}
SILENT = {"gh03": range(25, 35)}


def generate(cfg: dict) -> list[dict]:
    rng = random.Random(cfg["dataset"]["seed"])
    start = iotcore.parse_ts(cfg["dataset"]["start"])
    step = cfg["dataset"]["tick_seconds"]
    rows: list[dict] = []
    for dev in cfg["dataset"]["devices"]:
        t0, h0, s0 = BASE.get(dev, (22.0, 60.0, 55.0))
        soil = s0
        for tick in range(cfg["dataset"]["ticks"]):
            if tick in SILENT.get(dev, ()):
                continue
            ts = iotcore.to_iso(start + timedelta(seconds=tick * step))
            wave = math.sin(tick / cfg["dataset"]["ticks"] * math.pi)  # slow warm-up during the "morning"
            temp = t0 + 3.5 * wave + rng.gauss(0, 0.35)
            hum = h0 - 5.0 * wave + rng.gauss(0, 0.8)
            drain = 0.55 if dev == "gh04" else 0.2
            soil = max(5.0, soil - drain + rng.gauss(0, 0.15))
            if dev == "gh04" and tick == 51:
                soil += 38  # irrigation event
            if dev == "gh01" and tick == 30:
                soil += 18
            if dev == "gh02" and 8 <= tick <= 13:
                temp += 12.5  # heat event
            values = {"temperature": round(temp, 2), "humidity": round(min(hum, 99), 2),
                      "soil_moisture": round(min(soil, 99), 2)}
            if dev == "gh01" and tick == 5:
                values["humidity"] = None            # missing value
            if dev == "gh01" and tick == 20:
                values["temperature"] = 999.0         # anomalous sensor fault
            for metric, value in values.items():
                rows.append({"event_id": f"{dev}-{metric}-{tick:04d}", "device_id": dev, "timestamp": ts,
                             "metric": metric, "value": value, "unit": cfg["metrics"][metric]["unit"]})
    rows.sort(key=lambda r: (r["timestamp"], r["device_id"], r["metric"]))
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config")
    ap.add_argument("--reset", action="store_true", help="delete ALL existing tables' data first")
    ap.add_argument("--export-csv", help="also write the dataset to this CSV file")
    args = ap.parse_args()

    cfg = iotcore.load_config(args.config)
    conn = iotcore.connect(cfg["database"]["path"])
    iotcore.init_db(conn)
    if args.reset:
        for table in ("received_readings", "rejected_messages", "alerts", "device_status",
                      "system_events", "source_readings"):
            conn.execute(f"DELETE FROM {table}")
        conn.commit()
    rows = generate(cfg)
    conn.executemany("INSERT OR REPLACE INTO source_readings (event_id, device_id, timestamp, metric, value, unit)"
                     " VALUES (:event_id, :device_id, :timestamp, :metric, :value, :unit)", rows)
    conn.commit()
    print(f"source_readings: {len(rows)} rows for {len(cfg['dataset']['devices'])} devices "
          f"({rows[0]['timestamp']} .. {rows[-1]['timestamp']})")
    if args.export_csv:
        path = iotcore.resolve(args.export_csv)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
        print(f"CSV written to {path}")


if __name__ == "__main__":
    main()
