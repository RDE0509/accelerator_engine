"""Audit log (Admin and Privacy reviewer). Reading it is itself audited."""

from __future__ import annotations

import pandas as pd
import streamlit as st
from common import api, call


def render() -> None:
    st.title("📜 Audit log")
    client = api()
    c = st.columns([2, 2, 1])
    action = c[0].text_input("Action (e.g. raw.read, approval.pii, gate.override)")
    obj = c[1].text_input("Object id (e.g. a run id)")
    limit = c[2].number_input("Rows", 10, 5000, 200, step=50)
    rows = (
        call(lambda: client.get("/audit", action=action or None, object_id=obj or None, limit=int(limit)))
        or []
    )
    if not rows:
        st.info("No entries.")
        return
    df = pd.DataFrame(rows)
    cols = [
        col
        for col in ["created_at", "action", "username", "outcome", "object_type", "object_id", "details"]
        if col in df.columns
    ]
    st.dataframe(df[cols], hide_index=True, width="stretch", height=560)
