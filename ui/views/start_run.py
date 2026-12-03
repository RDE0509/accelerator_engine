"""Start a run: upload a file increment, or start an incremental database run."""

from __future__ import annotations

import streamlit as st
from common import api, call, open_run


def render() -> None:
    st.title("▶️ Start a run")
    client = api()
    datasets = call(lambda: client.get("/datasets")) or []
    if not datasets:
        st.info("No datasets yet. An Admin registers them under **Administration**.")
        return
    by_name = {d["name"]: d for d in datasets}
    name = st.selectbox("Dataset", sorted(by_name), help="Datasets are registered by an Admin.")
    ds = by_name[name]
    cfg = ds.get("config") or {}
    c = st.columns(3)
    c[0].metric("Template", ds["template_name"])
    c[1].metric("Source", ds["source_kind"])
    c[2].metric("Target table", f"published.{(cfg.get('target') or {}).get('table') or name}")

    if ds["source_kind"] == "file":
        st.markdown(
            "Each uploaded file is **one increment**, appended after approval. "
            "CSV up to 200 MB, Excel (.xlsx) up to 50 MB."
        )
        f = st.file_uploader("File", type=["csv", "xlsx"], accept_multiple_files=False)
        if st.button("Upload and start", type="primary", disabled=f is None):
            assert f is not None
            with st.spinner("Uploading… the security scan is the first step of the run"):
                run = call(
                    lambda: client.post(
                        f"/datasets/{name}/runs/upload", files={"file": (f.name, f.getvalue())}
                    ),
                    success="Run started",
                )
            if run:
                open_run(run["id"])
    else:
        src = cfg.get("source", {})
        st.markdown(
            f"Reads only rows newer than the saved watermark on **{src.get('watermark_column')}** from "
            f"`{src.get('table')}` (connection `{src.get('connection')}`). The watermark moves only after "
            "the whole run succeeds."
        )
        if cfg.get("schedule"):
            st.caption(f"Also scheduled by Airflow: `{cfg['schedule']}`")
        if st.button("Start incremental run", type="primary"):
            run = call(lambda: client.post(f"/datasets/{name}/runs"), success="Run started")
            if run:
                open_run(run["id"])
