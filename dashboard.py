"""Live dashboard (Streamlit + Plotly). Reads ONLY the ingested tables, never the source data.

Run:  streamlit run dashboard.py
"""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import iotcore

REFRESH_SECONDS = 2
iotcore.load_env()
CFG = iotcore.load_config()

st.set_page_config(page_title="GreenSense IoT Dashboard", page_icon="🌱", layout="wide")


@st.cache_resource
def get_conn():
    return iotcore.connect(CFG["database"]["path"])


def q(sql: str, params: tuple = ()) -> pd.DataFrame:
    try:
        return pd.read_sql_query(sql, get_conn(), params=params)
    except Exception as exc:  # e.g. database not initialised yet
        st.warning(f"Database not ready: {exc}")
        return pd.DataFrame()


def send_control(command: str) -> None:
    """Publish a simulator control command (needs the 'dashboard' MQTT credentials from .env)."""
    import paho.mqtt.publish as publish
    user, pw = iotcore.mqtt_credentials("dashboard")
    auth = {"username": user, "password": pw} if user else None
    try:
        publish.single(CFG["mqtt"]["control_topic"], command, qos=1, hostname=CFG["mqtt"]["host"],
                       port=CFG["mqtt"]["port"], auth=auth, client_id="iot-dashboard-ctl")
        st.sidebar.success(f"sent: {command}")
    except Exception as exc:
        st.sidebar.error(f"could not reach broker: {exc}")


# ------------------------------------------------------------------ sidebar
metrics = list(CFG["metrics"].keys())
st.sidebar.title("🌱 GreenSense")
st.sidebar.caption(CFG["project"])
metric = st.sidebar.selectbox("Metric", metrics, index=0)
window = st.sidebar.slider("Points per device in trend", 20, 500, 120, step=20)
live = st.sidebar.toggle("Live refresh", value=True, help=f"refreshes every {REFRESH_SECONDS} s")
st.sidebar.divider()
st.sidebar.subheader("Simulator control")
c1, c2 = st.sidebar.columns(2)
if c1.button("⏸ Pause"):
    send_control("pause")
if c2.button("▶ Resume"):
    send_control("resume")
if c1.button("⏮ Restart"):
    send_control("restart")
speed = c2.selectbox("Speed", [0.5, 1, 2, 4, 8], index=1, label_visibility="collapsed")
if st.sidebar.button(f"Set speed x{speed}"):
    send_control(f"speed:{speed}")
st.sidebar.divider()
st.sidebar.subheader("Alert rules (config.json)")
for rule in CFG["rules"]:
    st.sidebar.caption(f"• {rule['name']}: {rule['metric']} {rule['operator']} {rule['threshold']:g}")
st.sidebar.caption(f"• no_data: silent > {CFG['ingest']['no_data_timeout_s']} s")

st.title("Smart Greenhouse – live IoT dashboard")
SEV_ICON = {"critical": "🔴", "warning": "🟠"}


def render() -> None:
    totals = q("SELECT (SELECT COUNT(*) FROM received_readings) AS stored,"
               " (SELECT COUNT(*) FROM rejected_messages) AS rejected,"
               " (SELECT COUNT(*) FROM rejected_messages WHERE reason LIKE 'duplicate%') AS dup,"
               " (SELECT COUNT(*) FROM alerts) AS alerts")
    status = q("SELECT device_id, status, last_seen FROM device_status ORDER BY device_id")
    if totals.empty:
        return
    t = totals.iloc[0]
    online = int((status["status"] == "online").sum()) if not status.empty else 0
    k = st.columns(5)
    k[0].metric("Messages stored", f"{int(t.stored):,}")
    k[1].metric("Rejected / invalid", f"{int(t.rejected):,}", help="malformed, out of range, missing value, duplicate")
    k[2].metric("Duplicates refused", f"{int(t.dup):,}")
    k[3].metric("Alerts raised", f"{int(t.alerts):,}")
    k[4].metric("Devices online", f"{online} / {len(CFG['dataset']['devices'])}")

    # ---- device status + latest values
    latest = q("SELECT r.device_id, r.metric, r.value, r.unit, r.timestamp FROM received_readings r "
               "JOIN (SELECT device_id, metric, MAX(id) AS mid FROM received_readings GROUP BY device_id, metric) m "
               "ON r.id = m.mid")
    st.subheader("Device status and latest values")
    cols = st.columns(len(CFG["dataset"]["devices"]))
    for col, dev in zip(cols, CFG["dataset"]["devices"]):
        row = status[status.device_id == dev]
        state = row.status.iloc[0] if not row.empty else "unknown"
        badge = {"online": "🟢 ONLINE", "offline": "🔴 OFFLINE"}.get(state, "⚪ UNKNOWN")
        with col.container(border=True):
            st.markdown(f"**{dev}**  \n{badge}")
            for m in metrics:
                v = latest[(latest.device_id == dev) & (latest.metric == m)]
                col.caption(f"{m}: " + (f"**{v.value.iloc[0]:.1f} {v.unit.iloc[0]}**" if not v.empty else "—"))

    # ---- charts
    left, right = st.columns([3, 2])
    unit = CFG["metrics"][metric]["unit"]
    trend = q("SELECT device_id, timestamp, value FROM ("
              " SELECT device_id, timestamp, value, ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY id DESC) AS rn"
              " FROM received_readings WHERE metric = ?) WHERE rn <= ? ORDER BY timestamp", (metric, window))
    with left:
        st.subheader(f"Trend – {metric} ({unit})")
        if trend.empty:
            st.info("Waiting for data… start the simulator.")
        else:
            trend["timestamp"] = pd.to_datetime(trend["timestamp"])
            fig = px.line(trend, x="timestamp", y="value", color="device_id", markers=True,
                          labels={"value": f"{metric} ({unit})", "timestamp": "time", "device_id": "device"})
            for rule in CFG["rules"]:
                if rule["metric"] == metric:
                    fig.add_hline(y=rule["threshold"], line_dash="dash", line_color="crimson",
                                  annotation_text=rule["name"], annotation_position="top left")
            fig.update_layout(height=360, margin=dict(l=10, r=10, t=10, b=10),
                              legend=dict(orientation="h", y=1.1, x=0, title_text=""))
            st.plotly_chart(fig, width="stretch", key="trend")
    with right:
        st.subheader(f"Latest {metric} per device")
        cur = latest[latest.metric == metric]
        if cur.empty:
            st.info("No values yet.")
        else:
            fig = go.Figure(go.Bar(x=cur.device_id, y=cur.value, text=cur.value.round(1), textposition="outside",
                                   marker_color="#2E8B57"))
            for rule in CFG["rules"]:
                if rule["metric"] == metric:
                    fig.add_hline(y=rule["threshold"], line_dash="dash", line_color="crimson")
            fig.update_layout(height=360, margin=dict(l=10, r=10, t=10, b=10), yaxis_title=f"{unit}")
            st.plotly_chart(fig, width="stretch", key="latest")

    a, b = st.columns(2)
    alerts_by_rule = q("SELECT rule, device_id, COUNT(*) AS n FROM alerts GROUP BY rule, device_id")
    with a:
        st.subheader("Alerts by rule and device")
        if alerts_by_rule.empty:
            st.caption("No alerts yet.")
        else:
            fig = px.bar(alerts_by_rule, x="rule", y="n", color="device_id", barmode="stack",
                         labels={"n": "alerts"})
            fig.update_layout(height=280, margin=dict(l=10, r=10, t=10, b=10))
            st.plotly_chart(fig, width="stretch", key="alerts_chart")
    with b:
        st.subheader("Rejected messages by kind")
        rej = q("SELECT CASE WHEN reason LIKE 'duplicate%' THEN 'duplicate' "
                "WHEN reason LIKE 'missing measurement%' THEN 'missing value' "
                "WHEN reason LIKE 'value out of%' THEN 'out of range' ELSE 'malformed / other' END AS kind,"
                " COUNT(*) AS n FROM rejected_messages GROUP BY kind")
        if rej.empty:
            st.caption("Nothing rejected yet.")
        else:
            fig = px.bar(rej, x="n", y="kind", orientation="h", text="n", labels={"n": "messages", "kind": ""})
            fig.update_traces(marker_color="#C0392B", textposition="outside")
            fig.update_layout(height=280, margin=dict(l=10, r=30, t=10, b=10))
            st.plotly_chart(fig, width="stretch", key="rejected_chart")

    # ---- tables
    st.subheader("Alert history")
    al = q("SELECT id, created_at, severity, device_id, rule, message FROM alerts ORDER BY id DESC LIMIT 15")
    if al.empty:
        st.caption("No alerts recorded.")
    else:
        al["severity"] = al["severity"].map(lambda s: f"{SEV_ICON.get(s, '')} {s}")
        st.dataframe(al, hide_index=True, width="stretch")
    t1, t2 = st.tabs(["Rejected messages", "System event log"])
    with t1:
        st.dataframe(q("SELECT received_at, topic, reason, payload FROM rejected_messages ORDER BY id DESC LIMIT 15"),
                     hide_index=True, width="stretch")
    with t2:
        st.dataframe(q("SELECT ts, component, level, message FROM system_events ORDER BY id DESC LIMIT 20"),
                     hide_index=True, width="stretch")


@st.fragment(run_every=REFRESH_SECONDS if live else None)
def live_view() -> None:
    render()


live_view()
