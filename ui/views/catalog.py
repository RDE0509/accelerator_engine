"""Catalog & lineage: what each dataset is, its fields and glossary, and lineage across runs."""

from __future__ import annotations

import pandas as pd
import streamlit as st
from api import OPENMETADATA_URL, ApiError
from common import api, call, lineage_dot


def render() -> None:
    st.title("🕸️ Catalog & lineage")
    client = api()
    datasets = call(lambda: client.get("/datasets")) or []
    if not datasets:
        st.info("No datasets yet.")
        return
    name = st.selectbox("Dataset", sorted(d["name"] for d in datasets))
    ds = next(d for d in datasets if d["name"] == name)
    tpl = call(lambda: client.get(f"/templates/{ds['template_name']}")) or {}
    content = tpl.get("content", {})
    try:
        cat = client.get(f"/catalog/{name}")
    except ApiError:
        cat = None
    c = st.columns(4)
    c[0].metric("Template", content.get("title", ds["template_name"]))
    c[1].metric("Version", tpl.get("version", "—"))
    c[2].metric("Target table", cat["target_table"] if cat else "not published yet")
    score = cat.get("latest_quality_score") if cat else None
    c[3].metric("Latest quality", "—" if score is None else f"{score:.1f}")
    st.markdown(content.get("description", ""))
    st.caption(
        "Business key: " + ", ".join(content.get("business_key", [])) + f" · owner: {ds.get('owner') or '—'}"
    )
    tab_fields, tab_glossary, tab_lineage = st.tabs(["Fields", "Glossary", "Lineage across runs"])
    with tab_fields:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "field": f["name"],
                        "type": f.get("type"),
                        "required": f.get("required", False),
                        "personal data": (f.get("pii") or {}).get("class", ""),
                        "protection": (f.get("pii") or {}).get("method", ""),
                        "description": f.get("description", ""),
                        "synonyms": ", ".join(f.get("synonyms", [])[:5]),
                    }
                    for f in content.get("fields", [])
                ]
            ),
            hide_index=True,
            width="stretch",
        )
    with tab_glossary:
        glossary = content.get("glossary", [])
        if glossary:
            st.dataframe(
                pd.DataFrame(
                    [
                        {
                            "term": t["term"],
                            "definition": t["definition"],
                            "fields": ", ".join(t.get("fields", [])),
                        }
                        for t in glossary
                    ]
                ),
                hide_index=True,
                width="stretch",
            )
        else:
            st.info("This template has no glossary terms.")
    with tab_lineage:
        edges = call(lambda: client.get(f"/datasets/{name}/lineage")) or []
        keep = st.slider("Most recent runs", 1, 20, 3)
        run_ids = list(dict.fromkeys(e["run_id"] for e in reversed(edges)))[:keep]
        shown = [e for e in edges if e["run_id"] in run_ids]
        if shown:
            st.graphviz_chart(lineage_dot(shown), width="stretch")
        else:
            st.info("No lineage yet.")
        if OPENMETADATA_URL:
            st.markdown(
                f"Full catalog, column-level lineage and run history: "
                f"**[OpenMetadata]({OPENMETADATA_URL}/pipeline/rda_airflow.rda-{name})**"
            )
