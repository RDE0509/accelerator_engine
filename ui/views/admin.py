"""Administration (Admin only): register datasets and source connections, create users."""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd
import streamlit as st
from common import api, call

ROLES = ["admin", "steward", "privacy_reviewer", "viewer"]


def render() -> None:
    st.title("⚙️ Administration")
    client = api()
    t_ds, t_conn, t_users = st.tabs(["Datasets", "Source connections", "Users"])
    with t_ds:
        _datasets(client)
    with t_conn:
        _connections(client)
    with t_users:
        _users(client)


def _datasets(client: Any) -> None:
    datasets = call(lambda: client.get("/datasets")) or []
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "name": d["name"],
                    "template": d["template_name"],
                    "source": d["source_kind"],
                    "owner": d.get("owner"),
                    "config version": d.get("config_version"),
                    "schedule": (d.get("config") or {}).get("schedule") or "",
                }
                for d in datasets
            ]
        ),
        hide_index=True,
        width="stretch",
    )
    st.subheader("Register a dataset")
    templates = [t["name"] for t in (call(lambda: client.get("/templates")) or [])]
    connections = [c["name"] for c in (call(lambda: client.get("/connections")) or [])]
    kind = st.radio(
        "Source",
        ["file", "database"],
        horizontal=True,
        help="File: each upload is one increment. Database: incremental by a watermark column.",
    )
    with st.form("dataset", border=True):
        c = st.columns(3)
        name = c[0].text_input("Name (lower_snake_case)")
        template = c[1].selectbox("Template", templates)
        owner = c[2].text_input("Owner", "Data team")
        source: dict[str, Any] = {"kind": kind}
        schedule = None
        if kind == "database":
            d = st.columns(4)
            source["connection"] = d[0].selectbox("Connection", connections)
            source["table"] = d[1].text_input("Table or view")
            source["watermark_column"] = d[2].text_input("Watermark column", "updated_at")
            source["watermark_type"] = d[3].selectbox("Watermark type", ["timestamp", "date", "integer"])
            schedule = st.text_input("Schedule (cron, optional)", placeholder="0 * * * *") or None
        e = st.columns(4)
        currency = e[0].text_input("Default currency (ISO 4217)", "INR")
        area = e[1].selectbox("Area unit when values carry none", ["(detect)", "sqm", "sqft"])
        start = e[2].date_input("Reporting period start", date(2024, 1, 1))
        end = e[3].date_input("Reporting period end", date(2024, 12, 31))
        emails = st.text_input("Notification emails (comma separated)")
        table = st.text_input("Target table (default: the dataset name)")
        if st.form_submit_button("Register dataset", type="primary"):
            config: dict[str, Any] = {
                "source": source,
                "template": template,
                "currency": currency or None,
                "reporting_period": {"start": start.isoformat(), "end": end.isoformat()},
            }
            if area != "(detect)":
                config["source_area_unit"] = area
            if emails.strip():
                config["notifications"] = {"emails": [x.strip() for x in emails.split(",") if x.strip()]}
            if schedule:
                config["schedule"] = schedule
            if table.strip():
                config["target"] = {"table": table.strip()}
            if call(
                lambda: client.post(
                    "/datasets", json={"name": name, "owner": owner or None, "config": config}
                ),
                success=f"Dataset {name} registered",
            ):
                st.rerun()


def _connections(client: Any) -> None:
    conns = call(lambda: client.get("/connections")) or []
    st.dataframe(
        pd.DataFrame(
            [{k: c.get(k) for k in ("name", "kind", "host", "port", "database", "store")} for c in conns]
        ),
        hide_index=True,
        width="stretch",
    )
    st.caption("Credentials are stored encrypted and are never shown again. Use a read-only database user.")
    with st.form("connection", border=True):
        c = st.columns(3)
        name = c[0].text_input("Name (lower_snake_case)")
        host = c[1].text_input("Host", "postgres-source")
        port = c[2].number_input("Port", 1, 65535, 5432)
        d = st.columns(3)
        database = d[0].text_input("Database", "rda_demo")
        username = d[1].text_input("Username", "rda_reader")
        password = d[2].text_input("Password", type="password")
        if st.form_submit_button("Register connection", type="primary"):
            body = {
                "name": name,
                "kind": "postgresql",
                "host": host,
                "port": int(port),
                "database": database,
                "username": username,
                "password": password,
            }
            if call(lambda: client.post("/connections", json=body), success=f"Connection {name} registered"):
                st.rerun()


def _users(client: Any) -> None:
    users = call(lambda: client.get("/users")) or []
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "username": u["username"],
                    "roles": ", ".join(u["roles"]),
                    "active": u["is_active"],
                    "created": u["created_at"][:19],
                }
                for u in users
            ]
        ),
        hide_index=True,
        width="stretch",
    )
    with st.form("user", border=True):
        c = st.columns(3)
        username = c[0].text_input("Username")
        password = c[1].text_input("Password (12+ characters)", type="password")
        roles = c[2].multiselect("Roles", ROLES, default=["viewer"])
        if st.form_submit_button("Create user", type="primary"):
            if call(
                lambda: client.post(
                    "/users", json={"username": username, "password": password, "roles": roles}
                ),
                success=f"User {username} created",
            ):
                st.rerun()
