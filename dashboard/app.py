"""DigiPlus Network Monitor dashboard: streamlit run dashboard/app.py"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))  # so analysis/, detection/ can be imported

import plotly.graph_objects as go
import streamlit as st

from dashboard import data

COLOURS = {"Available": "#2e8b57", "Partially available": "#e69f00",
           "Down": "#d62728", "No reading": "#b0b0b0"}
COLUMNS = 24  # tiles per row


@st.cache_data(show_spinner="Reading data...")
def cached(name, version, *args):
    """version (file modification times) makes the cache notice file changes."""
    return getattr(data, name)(*args)


def path_setting(label, env_name, default):
    value = st.sidebar.text_input(label, os.environ.get(env_name, default))
    path = Path(value)
    return str(path if path.is_absolute() else ROOT / path)


def file_version(*paths):
    return tuple(os.path.getmtime(p) if os.path.exists(p) else 0 for p in paths)


st.set_page_config(page_title="DigiPlus Network Monitor", layout="wide")
st.title("DigiPlus Network Monitor")
db = path_setting("SQLite database", "DIGIPLUS_DB", "data/readings_4.db")
cells_csv = path_setting("Cell metadata", "DIGIPLUS_CELLS", "data/cells.csv")
maint_csv = path_setting("Maintenance windows", "DIGIPLUS_MAINTENANCE",
                         "data/maintenance.csv")
if st.sidebar.button("Refresh data"):
    st.cache_data.clear()

if not os.path.exists(db):
    st.error(f"Database not found: {db}")
    st.stop()
version = file_version(db, cells_csv, maint_csv)


def load(name, *args):
    """Return the result, or None after showing the error."""
    try:
        return cached(name, version, *args)
    except Exception as error:  # show the problem, keep other tabs working
        st.error(f"Could not load {name}: {error}")
        return None


summary = load("overview", db)
incident_rows = load("incidents", db, cells_csv, maint_csv)
sleeping_rows = load("sleeping", db)

tab_overview, tab_incidents, tab_cells, tab_sleeping = st.tabs(
    ["Network overview", "Incident monitoring", "Cell monitoring",
     "Sleeping cells"])


def count(rows, label=None):
    if rows is None:
        return "n/a"
    return sum(1 for r in rows if label is None or r["Classification"] == label)


with tab_overview:
    if summary:
        a, b, c, d = st.columns(4)
        a.metric("Unique readings", f"{summary['readings']:,}")
        b.metric("Cells", f"{summary['cells']:,}")
        c.metric("Total traffic (GB)", f"{summary['total_gb']:,.6f}")
        prb = summary["mean_prb"]
        d.metric("Mean PRB (%)", "n/a" if prb is None else f"{prb:.6f}")
    a, b, c = st.columns(3)
    a.metric("Planned incidents", count(incident_rows, "Planned"))
    b.metric("Unplanned incidents", count(incident_rows, "Unplanned"))
    c.metric("Sleeping-cell suspects",
             "n/a" if sleeping_rows is None
             else len({r["Cell"] for r in sleeping_rows}))
    st.caption("Site-level incidents use three consecutive down intervals.")

with tab_incidents:
    if incident_rows is not None:
        kinds = st.multiselect("Classification", ["Planned", "Unplanned"],
                               default=["Planned", "Unplanned"])
        dates = sorted({r["Start (UTC)"][:10] for r in incident_rows})
        days = st.multiselect("Start date (UTC)", dates, default=dates)
        shown = [r for r in incident_rows if r["Classification"] in kinds
                 and r["Start (UTC)"][:10] in days]
        st.write(f"{len(shown)} of {len(incident_rows)} incidents")
        if shown:
            st.dataframe(shown, hide_index=True)
        else:
            st.info("No incidents match these filters.")

with tab_cells:
    st.info("No latitude/longitude is available, so this is NOT a geographic "
            "map. Each square is one cell, ordered by cluster, site and cell.")
    times = load("timestamps", db)
    info = load("cell_info", db, cells_csv)
    if times and info:
        ts = st.select_slider("Timestamp (UTC)", options=times)
        readings = load("snapshot", db, ts) or {}
        ordered = sorted(info, key=lambda c: (info[c].get("cluster", ""),
                                              info[c].get("site_id", ""), c))
        colour_by = st.radio("Colour by", ["Status", "PRB (%)", "Traffic (GB)"],
                             horizontal=True)
        table = []
        for cell in ordered:
            values = readings.get(cell, {"Status": "No reading"})
            table.append({"Cell": cell,
                          "Site": info[cell].get("site_id", ""),
                          "Cluster": info[cell].get("cluster", ""),
                          "Inventory status": info[cell].get("status", ""),
                          **values})

        figure = go.Figure()

        def add(indexes, marker, name):
            figure.add_trace(go.Scatter(
                x=[i % COLUMNS for i in indexes],
                y=[i // COLUMNS for i in indexes], mode="markers", name=name,
                marker=dict(symbol="square", size=18, **marker),
                text=["<br>".join(f"{k}: {v}" for k, v in table[i].items())
                      for i in indexes], hoverinfo="text"))

        if colour_by == "Status":
            for status, colour in COLOURS.items():
                add([i for i, r in enumerate(table) if r["Status"] == status],
                    {"color": colour}, status)
        else:
            known = [i for i, r in enumerate(table)
                     if r.get(colour_by) is not None]
            add([i for i in range(len(table)) if i not in set(known)],
                {"color": COLOURS["No reading"]}, "No value")
            add(known, {"color": [table[i][colour_by] for i in known],
                        "colorscale": "Viridis", "showscale": True,
                        "colorbar": {"title": colour_by}}, colour_by)
        figure.update_xaxes(visible=False)
        figure.update_yaxes(visible=False, autorange="reversed")
        figure.update_layout(height=650, legend=dict(orientation="h"),
                             margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(figure)
        st.write(f"{len(table)} cells shown")
        st.dataframe(table, hide_index=True)

with tab_sleeping:
    if sleeping_rows:
        st.dataframe(sleeping_rows, hide_index=True)
        st.caption("Flagged: fully available, at most 10% of day-1 traffic for "
                   "the same time of day, for at least 6 quiet readings.")
        cell = st.selectbox("Cell evidence",
                            sorted({r["Cell"] for r in sleeping_rows}))
        profile = load("cell_day_profile", db, cell)
        if profile:
            clock = [f"{s // 12:02d}:{s % 12 * 5:02d}" for s in range(288)]
            figure = go.Figure()
            for name, values in zip(("Day 1", "Day 2"), profile):
                figure.add_trace(go.Scatter(x=clock, y=values, name=name,
                                            mode="lines"))
            figure.update_layout(xaxis_title="Time of day (UTC)",
                                 yaxis_title="GB per 5 minutes")
            st.plotly_chart(figure)
    elif sleeping_rows is not None:
        st.info("No sleeping cells detected.")