"""Overview: KPIs, what needs the current user's attention, recent runs, datasets."""

from __future__ import annotations

from collections import Counter

import pandas as pd
import streamlit as st
from common import RUN_COLUMNS, api, call, has, open_run, runs_frame


def render() -> None:
    st.title("🏠 Overview")
    client = api()
    runs = call(lambda: client.get("/runs", limit=200)) or []
    datasets = call(lambda: client.get("/datasets")) or []
    catalog = {c["dataset_id"]: c for c in (call(lambda: client.get("/catalog")) or [])}

    states = Counter(r["state"] for r in runs)
    c = st.columns(5)
    c[0].metric("Datasets", len(datasets))
    c[1].metric("Runs (last 200)", len(runs))
    c[2].metric("Waiting for approval", states.get("awaiting_approval", 0))
    c[3].metric("Succeeded", states.get("succeeded", 0))
    c[4].metric("Failed / blocked", states.get("failed", 0) + states.get("blocked", 0))

    waiting = [r for r in runs if r["state"] == "awaiting_approval"]
    mine = []
    for r in waiting:
        a = r.get("approvals") or {}
        if has("steward") and (not a.get("mapping") or not a.get("rules")):
            mine.append((r, "approve the mapping and rules"))
        elif has("privacy_reviewer") and not a.get("pii"):
            mine.append((r, "confirm the personal-data tags"))
    if has("steward"):
        mine += [
            (r, "publish gate stopped it: review, override or leave blocked")
            for r in runs
            if r["state"] == "blocked" and (r.get("reason") or "").startswith("Publish gate")
        ]
    if mine:
        st.subheader("✋ Needs your attention")
        for r, what in mine[:10]:
            col1, col2 = st.columns([5, 1])
            col1.markdown(f"**{r.get('dataset')}** · run `{r['id'][:8]}` · {what}")
            if col2.button("Open", key=f"open_{r['id']}"):
                open_run(r["id"])

    st.subheader("Recent runs")
    if runs:
        df = runs_frame(runs[:50])
        event = st.dataframe(
            df,
            hide_index=True,
            width="stretch",
            column_config=RUN_COLUMNS,
            on_select="rerun",
            selection_mode="single-row",
            key="recent_runs",
        )
        if event.selection.rows:
            open_run(df.iloc[event.selection.rows[0]]["run id"])
        st.caption("Select a row to open the run.")
    else:
        st.info("No runs yet. Start one from **Start a run**.")

    st.subheader("Datasets")
    rows = []
    for d in datasets:
        cat = catalog.get(d["id"], {})
        last = next((r for r in runs if r.get("dataset") == d["name"]), None)
        rows.append(
            {
                "dataset": d["name"],
                "template": d["template_name"],
                "source": d["source_kind"],
                "target table": cat.get("target_table", "— not published yet"),
                "latest quality": cat.get("latest_quality_score"),
                "last run": last["state"].replace("_", " ") if last else "—",
                "schedule": (d.get("config") or {}).get("schedule") or "",
            }
        )
    st.dataframe(
        pd.DataFrame(rows),
        hide_index=True,
        width="stretch",
        column_config={
            "latest quality": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.1f")
        },
    )
