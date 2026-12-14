"""
Daily Power Supply Position Dashboard
Reads from the gold Delta table via DuckDB.
Run: uv run streamlit run dashboard/app.py
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

DATA_DIR = Path("data")
GOLD_PATH = DATA_DIR / "gold" / "fact_state_daily_power"

STATE_LABELS = {
    "IN-KL": "Kerala",
    "IN-MH": "Maharashtra",
    "IN-PB": "Punjab",
}
STATE_COLORS = {
    "IN-KL": "#2ecc71",
    "IN-MH": "#3498db",
    "IN-PB": "#e74c3c",
}

st.set_page_config(
    page_title="India Power Supply Dashboard",
    page_icon="⚡",
    layout="wide",
)


@st.cache_data(ttl=60)
def load_gold() -> pd.DataFrame:
    if not GOLD_PATH.exists():
        return pd.DataFrame()
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    df = con.execute(f"""
        SELECT
            state_code,
            data_date::DATE AS data_date,
            energy_requirement_mu,
            energy_supplied_mu,
            energy_shortage_mu,
            COALESCE(energy_shortage_pct, 0.0) AS energy_shortage_pct,
            peak_demand_met_mw,
            peak_shortage_mw,
            COALESCE(peak_demand_mw, peak_demand_met_mw + peak_shortage_mw) AS peak_demand_mw,
            is_requirement_derived,
            is_fallback,
            source_code,
            quality_status,
            quality_flags
        FROM delta_scan('{GOLD_PATH}')
        WHERE is_current = true
        ORDER BY state_code, data_date
    """).fetchdf()
    df["state_label"] = df["state_code"].map(STATE_LABELS)
    return df


# ── Header ────────────────────────────────────────────────────────────────────

st.title("⚡ India Daily Power Supply Position")
st.caption("Source: SRLDC (Kerala) · NRLDC (Punjab) · WRLDC (Maharashtra) · Dec 6–12, 2026")

df = load_gold()

if df.empty:
    st.error("Gold table not found. Run `make all` from the project root first.")
    st.stop()

dates = sorted(df["data_date"].unique())
date_min, date_max = min(dates), max(dates)

# ── Sidebar filters ───────────────────────────────────────────────────────────

with st.sidebar:
    st.header("Filters")
    selected_states = st.multiselect(
        "States",
        options=list(STATE_LABELS.keys()),
        default=list(STATE_LABELS.keys()),
        format_func=lambda k: f"{STATE_LABELS[k]} ({k})",
    )
    date_range = st.date_input(
        "Date range",
        value=(date_min, date_max),
        min_value=date_min,
        max_value=date_max,
    )

if len(date_range) == 2:
    start_dt, end_dt = date_range
else:
    start_dt, end_dt = date_min, date_max

filtered = df[
    df["state_code"].isin(selected_states) &
    (df["data_date"] >= pd.Timestamp(start_dt)) &
    (df["data_date"] <= pd.Timestamp(end_dt))
].copy()

if filtered.empty:
    st.warning("No data for the selected filters.")
    st.stop()

# ── KPI cards ─────────────────────────────────────────────────────────────────

st.subheader("7-Day Summary")
cols = st.columns(len(selected_states))

for col, sc in zip(cols, selected_states):
    s = filtered[filtered["state_code"] == sc]
    total_supplied = s["energy_supplied_mu"].sum()
    total_shortage = s["energy_shortage_mu"].sum()
    avg_shortage_pct = s["energy_shortage_pct"].mean()
    max_peak = s["peak_demand_met_mw"].max()

    with col:
        st.markdown(f"#### {STATE_LABELS[sc]}")
        st.metric("Total Supplied", f"{total_supplied:,.1f} MU")
        st.metric(
            "Total Shortage",
            f"{total_shortage:,.2f} MU",
            delta=f"{avg_shortage_pct:.2f}% avg" if total_shortage > 0 else "0%",
            delta_color="inverse",
        )
        st.metric("Max Evening Peak", f"{max_peak:,.0f} MW")
        source = s["source_code"].iloc[0]
        req_note = "Derived" if s["is_requirement_derived"].any() else "Explicit"
        st.caption(f"Source: {source} · Requirement: {req_note}")

st.divider()

# ── Energy charts ─────────────────────────────────────────────────────────────

left, right = st.columns(2)

with left:
    st.subheader("Daily Energy Supplied (MU)")
    fig = px.line(
        filtered,
        x="data_date",
        y="energy_supplied_mu",
        color="state_label",
        markers=True,
        color_discrete_map={v: STATE_COLORS[k] for k, v in STATE_LABELS.items()},
        labels={"data_date": "Date", "energy_supplied_mu": "Energy Supplied (MU)", "state_label": "State"},
    )
    fig.update_layout(legend=dict(orientation="h", yanchor="bottom", y=1.02))
    st.plotly_chart(fig, use_container_width=True)

with right:
    st.subheader("Daily Energy Shortage (MU)")
    fig2 = px.bar(
        filtered,
        x="data_date",
        y="energy_shortage_mu",
        color="state_label",
        barmode="group",
        color_discrete_map={v: STATE_COLORS[k] for k, v in STATE_LABELS.items()},
        labels={"data_date": "Date", "energy_shortage_mu": "Shortage (MU)", "state_label": "State"},
    )
    fig2.update_layout(legend=dict(orientation="h", yanchor="bottom", y=1.02))
    st.plotly_chart(fig2, use_container_width=True)

# ── Peak demand chart ─────────────────────────────────────────────────────────

st.subheader("Evening Peak Demand (MW) — Met vs Unmet")

peak_rows = []
for _, row in filtered.iterrows():
    peak_rows.append({
        "state_label": row["state_label"],
        "data_date": row["data_date"],
        "type": "Met",
        "mw": row["peak_demand_met_mw"],
    })
    if row["peak_shortage_mw"] > 0:
        peak_rows.append({
            "state_label": row["state_label"],
            "data_date": row["data_date"],
            "type": "Shortage",
            "mw": row["peak_shortage_mw"],
        })

peak_df = pd.DataFrame(peak_rows)

fig3 = px.bar(
    peak_df,
    x="data_date",
    y="mw",
    color="type",
    facet_col="state_label",
    barmode="stack",
    color_discrete_map={"Met": "#3498db", "Shortage": "#e74c3c"},
    labels={"data_date": "Date", "mw": "MW", "type": ""},
)
fig3.update_layout(legend=dict(orientation="h", yanchor="bottom", y=1.05))
fig3.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
st.plotly_chart(fig3, use_container_width=True)

# ── Shortage % heatmap ────────────────────────────────────────────────────────

st.subheader("Shortage % Heatmap")
pivot = filtered.pivot(index="state_label", columns="data_date", values="energy_shortage_pct")
pivot.columns = [str(d.date()) if hasattr(d, "date") else str(d) for d in pivot.columns]

fig4 = go.Figure(go.Heatmap(
    z=pivot.values,
    x=pivot.columns.tolist(),
    y=pivot.index.tolist(),
    colorscale=[[0, "#eafaf1"], [0.5, "#f39c12"], [1, "#c0392b"]],
    text=[[f"{v:.2f}%" for v in row] for row in pivot.values],
    texttemplate="%{text}",
    showscale=True,
    colorbar=dict(title="Shortage %"),
    zmin=0,
))
fig4.update_layout(height=200, margin=dict(t=10, b=10))
st.plotly_chart(fig4, use_container_width=True)

# ── Raw data table ────────────────────────────────────────────────────────────

with st.expander("Raw Gold Data"):
    display_cols = [
        "state_label", "data_date", "energy_requirement_mu",
        "energy_supplied_mu", "energy_shortage_mu", "energy_shortage_pct",
        "peak_demand_met_mw", "peak_shortage_mw",
        "is_requirement_derived", "source_code", "quality_status",
    ]
    st.dataframe(
        filtered[display_cols].rename(columns={"state_label": "state"}),
        use_container_width=True,
        hide_index=True,
    )
