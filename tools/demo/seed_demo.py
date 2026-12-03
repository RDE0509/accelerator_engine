"""Seed demo users, the demo source connection and demo datasets through the API (synthetic data only).

    python -m tools.demo.seed_demo --api http://localhost:8000
Reads RDA_ADMIN_USER / RDA_ADMIN_PASSWORD and RDA_SOURCE_READER_PASSWORD from the environment.
Writes generated demo user passwords to data/demo_users.json (local only, never commit it).
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
from pathlib import Path

import httpx

PERIOD = {"start": "2024-01-01", "end": "2024-12-31"}
DB_DATASETS = {
    "units_db": ("unit_inventory", "units"),
    "rent_roll_db": ("rent_roll", "rent_roll"),
    "bookings_db": ("bookings", "bookings"),
    "properties_db": ("property_master", "properties"),
}
FILE_DATASETS = {
    "units_files": "unit_inventory",
    "rent_roll_files": "rent_roll",
    "bookings_files": "bookings",
    "properties_files": "property_master",
}
USERS = {"steward": ["steward"], "privacy": ["privacy_reviewer"], "viewer": ["viewer"]}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--api", default=os.environ.get("RDA_API", "http://api:8000"))
    p.add_argument(
        "--users-file", type=Path, default=Path(os.environ.get("RDA_DEMO_USERS_FILE", "data/demo_users.json"))
    )
    a = p.parse_args()
    c = httpx.Client(base_url=a.api, timeout=60)
    tok = (
        c.post(
            "/auth/token",
            data={
                "username": os.environ.get("RDA_ADMIN_USER", "admin"),
                "password": os.environ["RDA_ADMIN_PASSWORD"],
            },
        )
        .raise_for_status()
        .json()
    )
    h = {"Authorization": f"Bearer {tok['access_token']}"}
    users = json.loads(a.users_file.read_text()) if a.users_file.exists() else {}
    for name, roles in USERS.items():
        if name in users:
            continue
        password = secrets.token_urlsafe(16)
        r = c.post("/users", json={"username": name, "password": password, "roles": roles}, headers=h)
        if r.status_code == 201:
            users[name] = password
    a.users_file.parent.mkdir(parents=True, exist_ok=True)
    a.users_file.write_text(json.dumps(users, indent=2))
    r = c.post(
        "/connections",
        json={
            "name": "demo_source",
            "kind": "postgresql",
            "host": "postgres-source",
            "port": 5432,
            "database": "rda_demo",
            "username": "rda_reader",
            "password": os.environ["RDA_SOURCE_READER_PASSWORD"],
            "description": "Demo source (read-only role)",
        },
        headers=h,
    )
    print("connection demo_source:", r.status_code)
    for name, (template, table) in DB_DATASETS.items():
        cfg = {
            "source": {
                "kind": "database",
                "connection": "demo_source",
                "schema": "source_demo",
                "table": table,
                "watermark_column": "updated_at",
            },
            "template": template,
            "reporting_period": PERIOD,
            "schedule": "0 3 * * *",
            "notifications": {"emails": ["data-team@example.com"]},
        }
        r = c.post("/datasets", json={"name": name, "owner": "Data team", "config": cfg}, headers=h)
        print(f"dataset {name}:", r.status_code)
    for name, template in FILE_DATASETS.items():
        cfg = {
            "source": {"kind": "file"},
            "template": template,
            "reporting_period": PERIOD,
            "notifications": {"emails": ["data-team@example.com"]},
        }
        r = c.post("/datasets", json={"name": name, "owner": "Data team", "config": cfg}, headers=h)
        print(f"dataset {name}:", r.status_code)
    print(f"demo users written to {a.users_file}")


if __name__ == "__main__":
    main()
