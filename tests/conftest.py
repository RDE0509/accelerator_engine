"""Shared fixtures: an isolated environment per test (SQLite app DB and target, local object store,
built-in EICAR scanner, inline orchestrator), seeded roles/templates/users, and synthetic data."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from rda.core.config import Settings, set_settings
from rda.core.db import create_all
from rda.orchestration.notifications import Message, register_notifier, unregister_notifier

ROOT = Path(__file__).resolve().parents[1]
PASSWORD = "correct-horse-battery-staple"
USERS = {
    "admin": ["admin"],
    "steward": ["steward"],
    "steward2": ["steward"],
    "privacy": ["privacy_reviewer"],
    "viewer": ["viewer"],
    "multi": ["steward", "privacy_reviewer"],
}


class CaptureNotifier:
    name = "capture"

    def __init__(self) -> None:
        self.messages: list[Message] = []

    def send(self, msg: Message) -> None:
        self.messages.append(msg)

    def events(self) -> list[str]:
        return [m.event for m in self.messages]


def make_settings(tmp: Path, **overrides: Any) -> Settings:
    base: dict[str, Any] = dict(
        env="test",
        app_db_url=f"sqlite:///{(tmp / 'app.db').as_posix()}",
        target_db_url=f"sqlite:///{(tmp / 'target.db').as_posix()}",
        target_kind="sqlite",
        storage_backend="local",
        local_storage_root=tmp / "objects",
        work_dir=tmp / "work",
        malware_scanner="builtin",
        orchestrator="inline",
        openlineage_transport="file",
        openlineage_file=tmp / "openlineage" / "events.jsonl",
        tokenisation_key=SecretStr("synthetic-test-key-only"),
        tokenisation_key_id="test-k1",
        connection_store="file",
        connection_store_file=tmp / "secrets" / "connections.enc",
        connection_store_key=SecretStr("synthetic-test-connection-key"),
        notifiers=["log", "capture"],
        jwt_secret=SecretStr("test-jwt-secret-for-unit-tests-only-32b"),
        bcrypt_rounds=4,
    )
    base.update(overrides)
    s = Settings(_env_file=None, **base)  # type: ignore[call-arg]
    return s.with_tunables({"retries": {"wait_seconds": [0, 0, 0]}})


@pytest.fixture(scope="session")
def synthetic(tmp_path_factory: pytest.TempPathFactory) -> Path:
    from tools.synthetic.generator import generate

    out = tmp_path_factory.mktemp("synthetic")
    generate(out)
    return out


@pytest.fixture
def manifest(synthetic: Path) -> dict[str, Any]:
    import json

    data = json.loads((synthetic / "manifest.json").read_text(encoding="utf-8"))
    return {f["name"]: f for f in data["files"]}


@pytest.fixture
def capture() -> Iterator[CaptureNotifier]:
    cap = CaptureNotifier()
    register_notifier(cap)
    yield cap
    unregister_notifier("capture")


@pytest.fixture
def env(tmp_path: Path, capture: CaptureNotifier) -> Iterator[Settings]:
    settings = make_settings(tmp_path)
    set_settings(settings)
    create_all()
    from rda.cli import seed

    os.environ.pop("RDA_ADMIN_PASSWORD", None)
    seed("admin", PASSWORD)
    _create_users()
    yield settings
    set_settings(None)


def _create_users() -> None:
    from sqlalchemy import select

    from rda.api.auth.security import hash_password
    from rda.core.db import session_scope
    from rda.models import Role, User

    with session_scope() as s:
        for name, roles in USERS.items():
            if name == "admin":
                continue
            role_rows = [s.scalar(select(Role).where(Role.name == r)) for r in roles]
            s.add(
                User(username=name, password_hash=hash_password(PASSWORD), roles=[r for r in role_rows if r])
            )


@pytest.fixture
def client(env: Settings) -> TestClient:
    from rda.api.main import create_app

    return TestClient(create_app())


@pytest.fixture
def tokens(client: TestClient) -> dict[str, dict[str, str]]:
    out = {}
    for name in USERS:
        r = client.post("/auth/token", data={"username": name, "password": PASSWORD})
        assert r.status_code == 200, r.text
        out[name] = {"Authorization": f"Bearer {r.json()['access_token']}"}
    return out


# ---- API helpers -------------------------------------------------------------------------------------------


def register_file_dataset(
    client: TestClient, h: dict[str, str], name: str, template: str, **cfg: Any
) -> dict[str, Any]:
    body = {"name": name, "config": {"source": {"kind": "file"}, "template": template, **cfg}}
    r = client.post("/datasets", json=body, headers=h)
    assert r.status_code == 201, r.text
    return r.json()


def upload(
    client: TestClient, h: dict[str, str], dataset: str, path: Path, name: str | None = None
) -> dict[str, Any]:
    with open(path, "rb") as fh:
        r = client.post(
            f"/datasets/{dataset}/runs/upload", files={"file": (name or path.name, fh)}, headers=h
        )
    assert r.status_code == 202, r.text
    return client.get(f"/runs/{r.json()['id']}", headers=h).json()


def approve_all(
    client: TestClient,
    tokens: dict[str, dict[str, str]],
    run_id: str,
    mapping_overrides: dict[str, str | None] | None = None,
    disabled_rules: list[str] | None = None,
) -> dict[str, Any]:
    """Steward approves the proposed mapping and rules; Privacy reviewer confirms every PII candidate."""
    prof = client.get(f"/runs/{run_id}/profile", headers=tokens["steward"]).json()
    mapping = {i["source_column"]: i["field"] for i in prof["mapping"]["items"]}
    mapping.update(mapping_overrides or {})
    r = client.post(f"/runs/{run_id}/approvals/mapping", json={"mapping": mapping}, headers=tokens["steward"])
    assert r.status_code == 200, r.text
    decisions = [{"column": f["column"], "confirmed": True} for f in prof["pii_findings"]]
    r = client.post(f"/runs/{run_id}/approvals/pii", json={"decisions": decisions}, headers=tokens["privacy"])
    assert r.status_code == 200, r.text
    r = client.post(
        f"/runs/{run_id}/approvals/rules",
        json={"disabled_rules": disabled_rules or []},
        headers=tokens["steward"],
    )
    assert r.status_code == 200, r.text
    return client.get(f"/runs/{run_id}", headers=tokens["admin"]).json()
