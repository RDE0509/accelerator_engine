"""Target tables: the clean (published) rows appended to the target database, and the quarantine table."""

from __future__ import annotations

from typing import Any

import pandas as pd
import streamlit as st
from common import api, call, has


def render() -> None:
    st.title("🗄️ Target tables (clean data)")
    st.caption(
        "What landed in the target database. Personal data is only ever stored protected (masked, tokenised or "
        "dropped). Tables are append-only: one block of rows per run (`_run_id`)."
    )
    client = api()
    datasets = call(lambda: client.get("/datasets")) or []
    if not datasets:
        st.info("No datasets yet.")
        return
    names = sorted(d["name"] for d in datasets)
    default = st.session_state.get("tables_dataset")
    name = st.selectbox("Dataset", names, index=names.index(default) if default in names else 0)
    st.session_state["tables_dataset"] = name
    runs = [
        r
        for r in (call(lambda: client.get("/runs", dataset=name, limit=500)) or [])
        if r.get("rows_published") or r.get("rows_quarantined")
    ]
    labels = {
        r[
            "id"
        ]: f"{r['created_at'][:16].replace('T', ' ')} · {r['id'][:8]} · +{r.get('rows_published') or 0} rows"
        for r in runs
    }
    c = st.columns([3, 1])
    run_id = c[0].selectbox("Load (run)", ["(all runs)", *labels], format_func=lambda i: labels.get(i, i))
    size = c[1].selectbox("Rows per page", [50, 100, 500, 1000], index=1)
    selected = None if run_id == "(all runs)" else run_id

    kinds = [("published", "✅ Published (clean)")]
    if has("admin", "steward", "privacy_reviewer"):
        kinds.append(("quarantine", "⛔ Quarantine (with reasons)"))
    tabs = st.tabs([label for _, label in kinds])
    for tab, (kind, _) in zip(tabs, kinds, strict=True):
        with tab:
            _table(client, name, kind, selected, size)


def _table(client: Any, name: str, kind: str, run_id: str | None, size: int) -> None:
    key = f"page_{kind}_{name}_{run_id}_{size}"
    page = st.session_state.get(key, 0)
    data = call(lambda: client.get(f"/datasets/{name}/{kind}", limit=size, offset=page * size, run_id=run_id))
    if data is None:
        return
    if not data["columns"]:
        st.info(f"`{kind}.{data['table']}` does not exist yet: the first run that writes to it creates it.")
        return
    total = data["total"]
    df = pd.DataFrame(data["rows"], columns=data["columns"])
    m = st.columns(3)
    m[0].metric("Table", f"{data['schema_name']}.{data['table']}")
    m[1].metric("Rows" + (" from this run" if run_id else ""), f"{total:,}")
    if "_run_id" in df.columns and not run_id:
        m[2].metric("Runs on this page", df["_run_id"].nunique())
    pages = max(1, -(-total // size))
    nav = st.columns([1, 2, 1])
    if nav[0].button("◀ Previous", disabled=page == 0, key=f"prev_{key}"):
        st.session_state[key] = page - 1
        st.rerun()
    nav[1].markdown(
        f"<div style='text-align:center'>page {page + 1} of {pages}</div>", unsafe_allow_html=True
    )
    if nav[2].button("Next ▶", disabled=page + 1 >= pages, key=f"next_{key}"):
        st.session_state[key] = page + 1
        st.rerun()
    business = [col for col in df.columns if not col.startswith("_")]
    system = [col for col in df.columns if col.startswith("_")]
    show_system = st.toggle(
        "Show system columns (_run_id, _loaded_at, _row_no, _key_id, _flags, _warnings)", key=f"sys_{key}"
    )
    st.dataframe(df[business + (system if show_system else [])], hide_index=True, width="stretch", height=480)
    st.download_button(
        "⬇️ This page as CSV",
        df.to_csv(index=False).encode(),
        file_name=f"{kind}_{name}_p{page + 1}.csv",
        key=f"csv_{key}",
    )
