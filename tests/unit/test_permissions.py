"""Permission matrix: every role against every endpoint matches the matrix in CLAUDE.md."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from rda.api.auth.permissions import MATRIX, Permission, Role

# (method, path, permission, json body)
ENDPOINTS: list[tuple[str, str, Permission, dict | None]] = [  # type: ignore[type-arg]
    (
        "post",
        "/users",
        Permission.CREATE_USERS,
        {"username": "newuser", "password": "x" * 12, "roles": ["viewer"]},
    ),
    ("get", "/users", Permission.CREATE_USERS, None),
    ("post", "/connections", Permission.REGISTER, {"name": "c1", "kind": "sqlite", "database": "x.db"}),
    ("get", "/connections", Permission.REGISTER, None),
    (
        "post",
        "/datasets",
        Permission.REGISTER,
        {"name": "d1", "config": {"source": {"kind": "file"}, "template": "unit_inventory"}},
    ),
    (
        "put",
        "/datasets/missing/config",
        Permission.REGISTER,
        {"source": {"kind": "file"}, "template": "bookings"},
    ),
    ("post", "/templates", Permission.REGISTER, {"yaml": "name: x"}),
    ("post", "/datasets/missing/runs", Permission.START_RUN, None),
    ("post", "/runs/missing/retry", Permission.START_RUN, None),
    ("post", "/runs/missing/approvals/mapping", Permission.APPROVE_MAPPING_RULES, {"mapping": {}}),
    ("post", "/runs/missing/approvals/rules", Permission.APPROVE_MAPPING_RULES, {"disabled_rules": []}),
    ("post", "/runs/missing/approvals/pii", Permission.CONFIRM_PII, {"decisions": []}),
    ("post", "/runs/missing/override", Permission.OVERRIDE_GATE, {"reason": "a written reason here"}),
    ("get", "/runs/missing/quarantine", Permission.DOWNLOAD_QUARANTINE, None),
    ("get", "/runs/missing/reports/quality_report.json", Permission.DOWNLOAD_REPORTS, None),
    ("get", "/runs/missing/profile", Permission.DOWNLOAD_REPORTS, None),
    ("get", "/runs/missing/raw", Permission.READ_RAW, None),
    ("get", "/runs", Permission.READ_STATUS, None),
    ("get", "/runs/missing", Permission.READ_STATUS, None),
    ("get", "/runs/missing/results", Permission.READ_STATUS, None),
    ("get", "/runs/missing/lineage", Permission.READ_STATUS, None),
    ("get", "/runs/missing/openlineage", Permission.READ_STATUS, None),
    ("get", "/runs/missing/approvals", Permission.READ_STATUS, None),
    ("get", "/datasets", Permission.READ_STATUS, None),
    ("get", "/templates", Permission.READ_STATUS, None),
    ("get", "/catalog", Permission.READ_STATUS, None),
    ("get", "/datasets/missing/published", Permission.DOWNLOAD_REPORTS, None),
    ("get", "/datasets/missing/quarantine", Permission.DOWNLOAD_QUARANTINE, None),
    ("get", "/audit", Permission.READ_AUDIT, None),
    ("delete", "/runs/missing/files", Permission.DELETE_RUN_FILES, None),
]

ROLE_USER = {Role.ADMIN: "admin", Role.STEWARD: "steward", Role.PRIVACY: "privacy", Role.VIEWER: "viewer"}


@pytest.mark.parametrize(
    ("method", "path", "perm", "body"), ENDPOINTS, ids=[f"{m} {p}" for m, p, _, _ in ENDPOINTS]
)
def test_every_role_against_every_endpoint(
    client: TestClient, tokens: dict, method: str, path: str, perm: Permission, body: dict | None
) -> None:  # type: ignore[type-arg]
    for role, user in ROLE_USER.items():
        kwargs = {"headers": tokens[user]}
        if body is not None:
            kwargs["json"] = body
        resp = getattr(client, method)(path, **kwargs)
        if role in MATRIX[perm]:
            assert resp.status_code != 403, (role, path, resp.text)
        else:
            assert resp.status_code == 403, (role, path, resp.status_code)


def test_matrix_matches_claude_md() -> None:
    a, s, p, v = Role.ADMIN, Role.STEWARD, Role.PRIVACY, Role.VIEWER
    expected = {
        Permission.CREATE_USERS: {a},
        Permission.REGISTER: {a},
        Permission.START_RUN: {a, s},
        Permission.APPROVE_MAPPING_RULES: {s},
        Permission.CONFIRM_PII: {p},
        Permission.OVERRIDE_GATE: {s},
        Permission.DOWNLOAD_QUARANTINE: {a, s, p},
        Permission.DOWNLOAD_REPORTS: {a, s, p, v},
        Permission.READ_RAW: {a, p},
        Permission.READ_STATUS: {a, s, p, v},
        Permission.READ_AUDIT: {a, p},
    }
    for perm, roles in expected.items():
        assert MATRIX[perm] == roles, perm


def test_admin_cannot_approve_data() -> None:
    for perm in (Permission.APPROVE_MAPPING_RULES, Permission.CONFIRM_PII, Permission.OVERRIDE_GATE):
        assert Role.ADMIN not in MATRIX[perm]


def test_unauthenticated_is_401(client: TestClient) -> None:
    assert client.get("/runs").status_code == 401
    assert client.get("/runs", headers={"Authorization": "Bearer nonsense"}).status_code == 401


def test_denials_are_audited(client: TestClient, tokens: dict) -> None:  # type: ignore[type-arg]
    client.get("/audit", headers=tokens["viewer"])
    rows = client.get("/audit", params={"action": "permission.denied"}, headers=tokens["admin"]).json()
    assert any(r["username"] == "viewer" and r["outcome"] == "denied" for r in rows)


def test_passwords_never_returned(client: TestClient, tokens: dict) -> None:  # type: ignore[type-arg]
    r = client.post(
        "/users",
        json={"username": "newbie", "password": "a-very-long-password", "roles": ["viewer"]},
        headers=tokens["admin"],
    )
    assert r.status_code == 201 and "password" not in r.text and "hash" not in r.text
    r = client.post(
        "/connections",
        json={
            "name": "src",
            "kind": "postgresql",
            "host": "h",
            "database": "d",
            "username": "u",
            "password": "s3cret-value",
        },
        headers=tokens["admin"],
    )
    assert r.status_code == 201 and "s3cret-value" not in r.text and "username" not in r.json()
    assert "s3cret-value" not in client.get("/connections", headers=tokens["admin"]).text


def test_login_failure(client: TestClient) -> None:
    assert client.post("/auth/token", data={"username": "admin", "password": "wrong"}).status_code == 401
