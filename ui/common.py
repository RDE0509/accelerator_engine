"""Shared UI helpers: session, roles, state badges, formatting."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pandas as pd
import streamlit as st
from api import Api, ApiError

STATE_STYLE = {
    "queued": ("⏳", "gray"),
    "scanning": ("🛡️", "blue"),
    "profiling": ("🔎", "blue"),
    "awaiting_approval": ("✋", "orange"),
    "validating": ("✅", "blue"),
    "masking": ("🕶️", "blue"),
    "publishing": ("📤", "blue"),
    "succeeded": ("🟢", "green"),
    "failed": ("🔴", "red"),
    "blocked": ("⛔", "red"),
}
ACTIVE = {"queued", "scanning", "profiling", "validating", "masking", "publishing"}
STAGES = ["secure", "ingest", "profile", "validate", "mask", "publish"]


def api() -> Api:
    return Api(st.session_state.get("token"))


def roles() -> set[str]:
    me = st.session_state.get("me") or {}
    return set(me.get("roles", []))


def has(*wanted: str) -> bool:
    return bool(roles() & set(wanted))


def state_label(state: str) -> str:
    icon, _ = STATE_STYLE.get(state, ("•", "gray"))
    return f"{icon} {state.replace('_', ' ')}"


def state_badge(state: str) -> None:
    icon, color = STATE_STYLE.get(state, ("•", "gray"))
    st.badge(state.replace("_", " "), icon=icon, color=color)


def call(fn: Callable[[], Any], success: str | None = None) -> Any:
    """Run an API call and show its error the way the API wrote it (cause + next action)."""
    try:
        out = fn()
    except ApiError as exc:
        if exc.status == 401:
            st.session_state.clear()
            st.error("Your session has expired. Please log in again.")
            st.stop()
        st.error(f"**{exc.status}** · {exc.detail}")
        return None
    if success:
        st.toast(success, icon="✅")
    return out


def fmt_int(v: Any) -> str:
    return "—" if v is None else f"{int(v):,}"


def runs_frame(runs: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "run id": r["id"],
            "dataset": r.get("dataset"),
            "state": state_label(r["state"]),
            "trigger": r.get("trigger"),
            "source": r.get("file_name") or r.get("source_kind"),
            "read": r.get("rows_read"),
            "published": r.get("rows_published"),
            "quarantined": r.get("rows_quarantined"),
            "quality": r.get("quality_score"),
            "created": pd.to_datetime(r["created_at"], utc=True).tz_convert(None)
            if r.get("created_at")
            else None,
        }
        for r in runs
    ]
    return pd.DataFrame(rows)


RUN_COLUMNS = {
    "quality": st.column_config.ProgressColumn("quality", min_value=0, max_value=100, format="%.1f"),
    "created": st.column_config.DatetimeColumn("created (UTC)", format="YYYY-MM-DD HH:mm"),
    "read": st.column_config.NumberColumn(format="%d"),
    "published": st.column_config.NumberColumn(format="%d"),
    "quarantined": st.column_config.NumberColumn(format="%d"),
}


def open_run(run_id: str) -> None:
    st.session_state["selected_run"] = run_id
    st.switch_page(st.session_state["pages"]["run"])


def lineage_dot(edges: list[dict[str, Any]], title: str = "") -> str:
    """Graphviz DOT for lineage edges (kind:ref nodes)."""
    shape = {
        "upload": "note",
        "raw_file": "folder",
        "table": "cylinder",
        "run": "ellipse",
        "staging": "folder",
        "report": "note",
        "quarantine_table": "cylinder",
        "published_table": "cylinder",
        "template_version": "component",
        "rule_set_version": "component",
    }
    color = {
        "published_table": "#2e7d32",
        "quarantine_table": "#c62828",
        "table": "#1565c0",
        "raw_file": "#6d4c41",
    }
    nodes: dict[str, tuple[str, str]] = {}
    lines = []
    for e in edges:
        for kind, ref in ((e["from_kind"], e["from_ref"]), (e["to_kind"], e["to_ref"])):
            key = f"{kind}:{ref}"
            label = ref if kind != "run" else f"run {ref[:8]}"
            if len(label) > 48:
                label = "…" + label[-46:]
            nodes[key] = (kind, f"{kind.replace('_', ' ')}\\n{label}")
        lines.append(
            f'"{e["from_kind"]}:{e["from_ref"]}" -> "{e["to_kind"]}:{e["to_ref"]}" [label="{e["stage"]}", fontsize=9];'
        )
    out = [
        "digraph G {",
        "rankdir=LR;",
        'node [fontname="Helvetica", fontsize=10, style=filled, fillcolor="#f5f5f5"];',
    ]
    if title:
        out.append(f'label="{title}"; labelloc=t;')
    for key, (kind, label) in nodes.items():
        c = color.get(kind, "#616161")
        out.append(
            f'"{key}" [label="{label}", shape={shape.get(kind, "box")}, color="{c}", fontcolor="{c}"];'
        )
    out += [*lines, "}"]
    return "\n".join(out)
