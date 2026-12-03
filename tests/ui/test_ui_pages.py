"""The Streamlit UI end to end, against the in-process API: every page renders for every role without errors,
the approval forms appear only for the right role, approving through the UI publishes the run, and the target
tables page shows the published clean rows."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

pytest.importorskip("streamlit", reason="UI tests need the ui dependency group: uv sync --group ui")
from streamlit.testing.v1 import AppTest

from tests.conftest import PASSWORD, register_file_dataset, upload
from tests.ui import support

UI = Path(__file__).resolve().parents[2] / "ui"
PAGES = ["overview", "start_run", "run_detail", "tables", "catalog", "admin", "audit"]
ROLE_PAGES = {
    "admin": PAGES,
    "steward": ["overview", "start_run", "run_detail", "tables", "catalog"],
    "privacy": ["overview", "run_detail", "tables", "catalog", "audit"],
    "viewer": ["overview", "run_detail", "tables", "catalog"],
}

SCRIPT = """
import sys
sys.path.insert(0, {ui!r})
import api
from tests.ui import support
api.Api.__init__ = support.init
import views.{page} as page
page.render()
"""


def _page(client: TestClient, user: str, page: str, run_id: str | None = None) -> AppTest:
    support.CLIENT = client
    token = client.post("/auth/token", data={"username": user, "password": PASSWORD}).json()["access_token"]
    at = AppTest.from_string(SCRIPT.format(ui=str(UI), page=page), default_timeout=60)
    at.session_state["token"] = token
    at.session_state["me"] = client.get("/users/me", headers={"Authorization": f"Bearer {token}"}).json()
    if run_id:
        at.session_state["selected_run"] = run_id
    return at.run()


def _labels(at: AppTest) -> set[str]:
    return {b.label for b in at.button}


def test_every_page_renders_for_every_role(client: TestClient, tokens: dict, synthetic: Path) -> None:  # type: ignore[type-arg]
    register_file_dataset(client, tokens["admin"], "rr_ui", "rent_roll", currency="INR")
    run = upload(client, tokens["steward"], "rr_ui", synthetic / "rent_roll" / "clean.csv")
    for user, pages in ROLE_PAGES.items():
        for page in pages:
            at = _page(client, user, page, run["id"])
            assert not at.exception, (user, page, [e.value for e in at.exception])
            assert not [e.value for e in at.error if "403" in e.value], (user, page)


def test_approvals_through_the_ui_publish_and_clean_rows_show_in_target(
    client: TestClient,
    tokens: dict,
    synthetic: Path,  # type: ignore[type-arg]
) -> None:
    register_file_dataset(client, tokens["admin"], "rr_ui", "rent_roll", currency="INR")
    run = upload(client, tokens["steward"], "rr_ui", synthetic / "rent_roll" / "clean.csv")
    assert run["state"] == "awaiting_approval"

    # roles: the steward sees mapping and rules, the privacy reviewer only personal data, the viewer nothing
    steward = _page(client, "steward", "run_detail", run["id"])
    assert {"Approve mapping", "Approve rules"} <= _labels(steward)
    assert "Confirm personal data" not in _labels(steward)
    privacy = _page(client, "privacy", "run_detail", run["id"])
    assert "Confirm personal data" in _labels(privacy) and "Approve mapping" not in _labels(privacy)
    assert not {"Approve mapping", "Approve rules", "Confirm personal data"} & _labels(
        _page(client, "viewer", "run_detail", run["id"])
    )

    # approve through the UI: each click posts the proposed values shown in the editors
    next(b for b in steward.button if b.label == "Approve mapping").click().run()
    assert not steward.exception
    steward = _page(client, "steward", "run_detail", run["id"])
    next(b for b in steward.button if b.label == "Approve rules").click().run()
    privacy = _page(client, "privacy", "run_detail", run["id"])
    next(b for b in privacy.button if b.label == "Confirm personal data").click().run()
    assert not privacy.exception

    done = client.get(f"/runs/{run['id']}", headers=tokens["viewer"]).json()
    assert done["state"] == "succeeded", done["reason"]
    approvals = client.get(f"/runs/{run['id']}/approvals", headers=tokens["viewer"]).json()
    assert {a["kind"] for a in approvals} >= {"mapping", "rules", "pii"}
    assert len({a["approved_by"] for a in approvals}) == 2  # steward + privacy reviewer

    # target tables page: the clean rows are there, personal data protected
    tables = _page(client, "viewer", "tables")
    assert not tables.exception
    metrics = {m.label: m.value for m in tables.metric}
    assert metrics["Table"] == "published.rr_ui"
    assert metrics["Rows"] == f"{done['rows_published']:,}"
    (df,) = [d.value for d in tables.dataframe]
    assert len(df) == min(100, done["rows_published"])
    emails, names = df["tenant_email"].dropna(), df["tenant_name"].dropna()  # vacant units have no tenant
    assert len(emails) and emails.str.fullmatch(r"[0-9a-f]{64}").all()  # tokenised, never the address
    assert len(names) and names.str.contains(r"\*").all()  # masked
