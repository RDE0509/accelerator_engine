"""Real Estate Data Accelerator: demo UI (Streamlit) over the REST API.

    uv run --group ui streamlit run ui/app.py        (or the `ui` service: http://localhost:8501)

The API remains the system of record: this UI only calls it with the logged-in user's token.
"""

from __future__ import annotations

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))

from api import AIRFLOW_URL, MINIO_URL, OPENMETADATA_URL, PUBLIC_API_URL, Api, ApiError
from common import has
from views import admin, audit, catalog, overview, run_detail, start_run, tables

st.set_page_config(page_title="Real Estate Data Accelerator", page_icon="🏢", layout="wide")


def login_page() -> None:
    st.title("🏢 Real Estate Data Accelerator")
    st.caption("Ingest · profile · validate · protect · publish — sign in with your RDA account.")
    client = Api()
    if not client.health():
        st.error("The RDA API is not reachable. Start the stack first (`make up` / `.\\make.ps1 up`).")
        st.stop()
    with st.form("login", border=True):
        username = st.text_input("Username")
        password = st.text_input("Password", type="password")
        if st.form_submit_button("Sign in", type="primary", width="stretch"):
            try:
                token = client.login(username, password)
                st.session_state["token"] = token
                st.session_state["me"] = Api(token).get("/users/me")
                st.rerun()
            except ApiError as exc:
                st.error(exc.detail)
    with st.expander("Demo accounts"):
        st.markdown(
            "- **admin**: password `RDA_ADMIN_PASSWORD` in `.env` — users, connections, datasets\n"
            "- **steward**, **privacy**, **viewer**: passwords in `data/demo_users.json` (written by `make seed`)\n\n"
            "Separation of duties: the person who confirms personal data (privacy) cannot approve rules (steward)."
        )


def sidebar() -> None:
    me = st.session_state["me"]
    with st.sidebar:
        st.markdown(f"**{me['username']}**")
        st.caption(" · ".join(r.replace("_", " ") for r in me["roles"]))
        if st.button("Sign out", width="stretch"):
            st.session_state.clear()
            st.rerun()
        st.divider()
        st.caption("Linked tools")
        st.markdown(f"[API docs]({PUBLIC_API_URL}/docs) · [Airflow]({AIRFLOW_URL}) · [MinIO]({MINIO_URL})")
        if OPENMETADATA_URL:
            st.markdown(f"[OpenMetadata catalog & lineage]({OPENMETADATA_URL})")


def main() -> None:
    if "token" not in st.session_state:
        st.navigation([st.Page(login_page, title="Sign in", icon="🔐")]).run()
        return
    pages = {
        "overview": st.Page(overview.render, title="Overview", icon="🏠", default=True, url_path="overview"),
        "start": st.Page(start_run.render, title="Start a run", icon="▶️", url_path="start"),
        "run": st.Page(run_detail.render, title="Run details & approvals", icon="🧾", url_path="run"),
        "tables": st.Page(tables.render, title="Target tables (clean data)", icon="🗄️", url_path="tables"),
        "catalog": st.Page(catalog.render, title="Catalog & lineage", icon="🕸️", url_path="catalog"),
        "admin": st.Page(admin.render, title="Administration", icon="⚙️", url_path="admin"),
        "audit": st.Page(audit.render, title="Audit log", icon="📜", url_path="audit"),
    }
    st.session_state["pages"] = pages
    nav = {"Work": [pages["overview"], pages["run"], pages["tables"], pages["catalog"]]}
    if has("admin", "steward"):
        nav["Work"].insert(1, pages["start"])
    manage = []
    if has("admin"):
        manage.append(pages["admin"])
    if has("admin", "privacy_reviewer"):
        manage.append(pages["audit"])
    if manage:
        nav["Manage"] = manage
    sidebar()
    st.navigation(nav).run()


main()
