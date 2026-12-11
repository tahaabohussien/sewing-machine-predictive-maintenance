"""Real-time maintenance dashboard. Reads MongoDB only; panels refresh themselves every few seconds."""
from datetime import datetime, timezone
from math import sqrt
from zoneinfo import ZoneInfo

import plotly.graph_objects as go
import streamlit as st

import data

BLUE, CRITICAL, HIGH, INK, GRID = "#257de0", "#dc3c3d", "#f18a59", "#666666", "#e6e6e3"
THRESHOLD = 0.749
PHASE1 = {"precision": 0.623, "recall": 0.616}        # GBT on the Phase 1 test set
SENSORS = {"vibration_mm_s": ("Vibration (mm/s)", 3.591), "motor_temp_c": ("Motor temperature (°C)", 85.47),
           "oil_pressure_kpa": ("Oil pressure (kPa)", 192.89)}

st.set_page_config(page_title="Sewing machine maintenance", page_icon="🧵", layout="wide")
st.markdown("""<style>
.block-container {padding-top: 2rem; max-width: 1400px}
[data-testid="stMetric"] {background: #fff; border: 1px solid #e6e6e3; border-radius: 8px; padding: 12px 16px}
</style>""", unsafe_allow_html=True)
TZ = st.context.timezone or "UTC"


def style(fig, height=290, **layout):
    fig.update_layout(height=height, margin=dict(l=8, r=24, t=8, b=8), paper_bgcolor="#ffffff", plot_bgcolor="#ffffff",
                      font=dict(color=INK, size=13), bargap=0.35, barcornerradius=4, hovermode="closest",
                      legend=dict(orientation="h", y=1.14, x=0), **layout)
    fig.update_xaxes(gridcolor=GRID, zeroline=False)
    fig.update_yaxes(gridcolor=GRID, zeroline=False)
    return fig


def show(fig, key):
    st.plotly_chart(fig, key=key, config={"displayModeBar": False})


st.title("Sewing machine maintenance")
c1, c2, _ = st.columns([1, 1, 3])
window = c1.selectbox("Time window", [5, 15, 60], index=1, format_func=lambda m: f"Last {m} minutes")
line = c2.selectbox("Production line", ["All lines"] + [f"L{i:02d}" for i in range(1, 13)])
live, insights, machine, health = st.tabs(["Live floor", "Insights and actions", "Machine detail", "Model and pipeline"])


@st.fragment(run_every=2)
def live_tab():
    last = data.latest()
    if not last:
        st.info("Waiting for the first readings. Spark needs about 30 seconds to start.")
        return
    age = (datetime.now(timezone.utc) - last["sent_at"]).total_seconds()
    clock = datetime.now(timezone.utc).astimezone(ZoneInfo(TZ)).strftime("%H:%M:%S")
    if age < 20:
        st.caption(f"🟢 Live, updated {clock}")
    else:
        st.warning(f"No new readings for {age:.0f} seconds. Check the producer and Spark containers.")

    q = data.since(window, line)
    t = data.totals(q)
    if not t:
        st.info("No readings in this time window.")
        return
    k = st.columns(4)
    k[0].metric("Readings checked", f"{t['readings']:,}")
    k[1].metric("Alerts", f"{t['alerts']:,}", help=f"Failure risk at or above {THRESHOLD}")
    k[2].metric("Critical alerts", f"{t['critical']:,}", help="Failure risk at or above 0.90")
    k[3].metric("Alert rate", f"{t['alerts'] / t['readings']:.1%}")

    left, right = st.columns([3, 2])
    with left:
        step = {5: 10, 15: 30, 60: 120}[window]
        st.subheader(f"Alerts every {step} seconds" if step < 60 else "Alerts every 2 minutes")
        df = data.alerts_over_time(q, step)
        fig = go.Figure()
        for sev, colour in (("critical", CRITICAL), ("high", HIGH)):
            d = df[df.severity == sev] if len(df) else df
            if len(d):
                fig.add_bar(x=d.time.dt.tz_convert(TZ).dt.tz_localize(None), y=d.alerts, name=sev.capitalize(),
                            marker=dict(color=colour, line=dict(color="#fff", width=1)),
                            hovertemplate="%{x|%H:%M:%S}: %{y} " + sev + "<extra></extra>")
        show(style(fig, barmode="stack", showlegend=True), "time")
    with right:
        st.subheader("Alert rate by production line")
        df = data.by_line(window)
        if len(df):
            df["rate"] = df.alerts / df.readings
            fig = go.Figure(go.Bar(
                x=df.line, y=df.rate, customdata=df[["alerts", "readings"]],
                marker_color=[BLUE if line in ("All lines", l) else "#cce3fd" for l in df.line],
                hovertemplate="%{x}: %{y:.1%}<br>%{customdata[0]} alerts in %{customdata[1]} readings<extra></extra>"))
            fig.update_yaxes(tickformat=".0%", rangemode="tozero")
            show(style(fig), "lines")

    st.subheader("Service these machines first")
    queue = data.work_queue(q)
    if queue.empty:
        st.success("No machine needs attention in this time window.")
        return
    queue["severity"] = queue.severity.map({"critical": "🔴 Critical", "high": "🟠 High"})
    queue["last"] = queue["last"].dt.tz_convert(TZ).dt.strftime("%H:%M:%S")
    st.dataframe(queue[["_id", "line", "severity", "alerts", "risk", "cause", "action", "last"]], hide_index=True,
                 column_config={
                     "_id": "Machine", "line": "Line", "severity": "Severity", "alerts": "Alerts",
                     "risk": st.column_config.ProgressColumn("Highest risk", min_value=0, max_value=1, format="%.2f"),
                     "cause": "Likely cause", "action": st.column_config.TextColumn("Corrective action", width="large"),
                     "last": "Last alert"})


@st.fragment(run_every=10)
def insights_tab():
    q = {**data.since(window, line), "simulated": False}        # findings use real data only
    t, causes = data.totals(q), data.by_cause(q)
    if not t or causes.empty:
        st.info("Not enough alerts in this time window yet.")
        return
    left, right = st.columns([1, 2])
    with left:
        st.subheader("What is causing the alerts")
        d = causes.iloc[::-1]
        fig = go.Figure(go.Bar(x=d.alerts, y=d.cause, orientation="h", marker_color=BLUE, text=d.alerts,
                               textposition="outside", cliponaxis=False, customdata=d.machines,
                               hovertemplate="%{y}: %{x} alerts on %{customdata} machines<extra></extra>"))
        style(fig, height=360)
        fig.update_xaxes(visible=False)
        fig.update_yaxes(showgrid=False)
        show(fig, "causes")
    with right:
        st.subheader("What to do about it")
        causes["share"] = 100 * causes.alerts / causes.alerts.sum()
        st.dataframe(causes[["cause", "share", "machines", "action"]], hide_index=True, column_config={
            "cause": "Likely cause", "share": st.column_config.NumberColumn("Share of alerts", format="%.0f%%"),
            "machines": "Machines", "action": st.column_config.TextColumn("Corrective action", width="large")})

    st.subheader("Findings for the maintenance manager")
    top = causes.iloc[0]
    st.markdown(f"- **{top.cause} is the main cause**, behind {top.share:.0f}% of alerts. {top.action}.")
    r = data.overdue(q)
    if r and r[0] > 1.5 * r[1]:
        st.markdown(f"- **Late servicing is costly.** Machines not serviced for more than {data.OVERDUE_DAYS:.0f} days "
                    f"raise alerts on {r[0]:.0%} of readings, against {r[1]:.1%} for the rest. "
                    f"Set the service interval below {data.OVERDUE_DAYS:.0f} days.")
    r = data.heavy_fabric(q)
    if r and r[0] > 1.1 * r[1]:
        st.markdown(f"- **Denim and wool strain the machines.** Their alert rate is {r[0]:.1%}, against {r[1]:.1%} for "
                    "lighter fabrics. Run heavy fabrics below 4,200 rpm and on recently serviced machines.")
    if line == "All lines":
        df = data.by_line(window)
        p = df.alerts.sum() / df.readings.sum()
        df["z"] = [(a / n - p) / sqrt(p * (1 - p) / n) for a, n in zip(df.alerts, df.readings)]
        w = df.loc[df.z.idxmax()]
        if w.z > 3:         # with 12 lines, smaller gaps appear by chance
            st.markdown(f"- **Line {w.line} stands out** with a {w.alerts / w.readings:.1%} alert rate, against "
                        f"{p:.1%} overall. Send the next inspection round there.")
        else:
            st.markdown("- **No production line stands out.** Differences between lines are within normal variation, "
                        "so assign technicians by machine, not by line.")


@st.fragment(run_every=2)
def machine_tab():
    names = data.machines(data.since(window, line))
    if not names:
        st.info("No readings in this time window.")
        return
    pick = st.selectbox("Machine", names, index=None, placeholder="Choose a machine, for example M0042", key="machine")
    if not pick:
        return
    df = data.machine_history(pick, window)
    if df.empty:
        st.info("No readings for this machine in this time window.")
        return
    if df.simulated.any():
        st.caption("Includes simulated readings from the incident demo.")
    # One normal reading does not clear a machine: keep showing its worst alert of the last 2 minutes.
    age = (datetime.now(timezone.utc) - df.sent_at).dt.total_seconds()
    recent = df[df.alert & (age <= 120)]
    if len(recent):
        worst = recent.loc[recent.risk.idxmax()]
        box = st.error if worst.severity == "critical" else st.warning
        times = "1 alert" if len(recent) == 1 else f"{len(recent)} alerts"
        box(f"**{worst.severity.capitalize()}: {times} in the last 2 minutes, highest risk {worst.risk:.2f}. "
            f"{worst.cause}.** {worst.action}.")
    else:
        st.success(f"No alerts in the last 2 minutes. Latest risk {df.iloc[-1].risk:.2f}.")
    x = df.sent_at.dt.tz_convert(TZ).dt.tz_localize(None)

    def history(col, limit):
        fig = go.Figure(go.Scatter(x=x, y=df[col], mode="lines+markers", line=dict(color=BLUE, width=2),
                                   marker=dict(size=8, line=dict(color="#fff", width=2)),
                                   hovertemplate="%{x|%H:%M:%S}: %{y:.2f}<extra></extra>"))
        fig.add_hline(y=limit, line=dict(color=INK, width=1.5, dash="6px,4px"))      # limit is named in the title
        return fig

    st.subheader("Failure risk")
    st.caption(f"Dashed line: alert threshold, {THRESHOLD}")
    fig = history("risk", THRESHOLD)
    fig.update_yaxes(range=[0, 1.05])
    show(style(fig, height=240), "m_risk")
    for col, (name, (title, limit)) in zip(st.columns(3), SENSORS.items()):
        with col:
            st.markdown(f"**{title}**")
            st.caption(f"Dashed line: normal limit, {limit:.1f}")
            show(style(history(name, limit), height=220), f"m_{name}")


@st.fragment(run_every=5)
def health_tab():
    t, recent = data.totals(data.since(window, line)), data.totals(data.since(1, "All lines"))
    if not t:
        st.info("No readings in this time window.")
        return
    st.subheader("Pipeline, last minute")
    k = st.columns(4)
    k[0].metric("Readings per second", f"{recent['readings'] / 60:.0f}" if recent else "0")
    k[1].metric("Sensor to database", f"{recent['latency_ms'] / 1000:.1f} s" if recent else "–",
                help="Average time from the producer sending a reading to the scored result being stored")

    st.subheader("Is the model still accurate?")
    st.caption("The replayed data includes what really happened, so predictions can be checked live. "
               "The model never sees this answer. In a real factory it would arrive a day later.")
    flagged, failed = t["tp"] + t["fp"], t["tp"] + t["fn"]
    k = st.columns(4)
    k[0].metric("Precision", f"{t['tp'] / flagged:.0%}" if flagged else "–",
                help="Of the machines flagged, the share that really failed")
    k[0].caption(f"Phase 1 test: {PHASE1['precision']:.0%}")
    k[1].metric("Recall", f"{t['tp'] / failed:.0%}" if failed else "–",
                help="Of the real failures, the share that was flagged")
    k[1].caption(f"Phase 1 test: {PHASE1['recall']:.0%}")
    k[2].metric("Failures caught", f"{t['tp']:,}")
    k[2].caption(f"{t['fn']:,} missed")
    k[3].metric("False alarms", f"{t['fp']:,}")
    k[3].caption(f"out of {t['fp'] + t['tn']:,} healthy readings")


for tab, draw in ((live, live_tab), (insights, insights_tab), (machine, machine_tab), (health, health_tab)):
    with tab:
        draw()
