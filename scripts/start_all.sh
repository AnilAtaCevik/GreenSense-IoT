#!/usr/bin/env bash
# Linux/macOS helper: starts broker, subscriber, dashboard and simulator in the correct order.
# Stop everything with Ctrl+C.
set -e
cd "$(dirname "$0")/.."
[ -f config/mosquitto.local.conf ] || python setup_broker.py
python generate_data.py --reset >/dev/null
mosquitto -c config/mosquitto.local.conf &  BROKER=$!;   sleep 2
python subscriber.py &                       SUB=$!;      sleep 2
streamlit run dashboard.py &                 DASH=$!;     sleep 5
trap 'kill $BROKER $SUB $DASH 2>/dev/null' EXIT
python simulator.py --interval 1 "$@"
wait
