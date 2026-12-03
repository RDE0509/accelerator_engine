"""Upload a file to a dataset through the API (used by `make run-file`).

python -m tools.demo.upload --dataset units_files --file data/synthetic/unit_inventory/clean.csv
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import httpx


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--api", default=os.environ.get("RDA_API", "http://localhost:8000"))
    p.add_argument("--dataset", required=True)
    p.add_argument("--file", required=True, type=Path)
    p.add_argument("--user", default=os.environ.get("RDA_ADMIN_USER", "admin"))
    a = p.parse_args()
    c = httpx.Client(base_url=a.api, timeout=300)
    tok = c.post("/auth/token", data={"username": a.user, "password": os.environ["RDA_ADMIN_PASSWORD"]})
    tok.raise_for_status()
    h = {"Authorization": f"Bearer {tok.json()['access_token']}"}
    with open(a.file, "rb") as fh:
        r = c.post(f"/datasets/{a.dataset}/runs/upload", files={"file": (a.file.name, fh)}, headers=h)
    r.raise_for_status()
    run = r.json()
    print(json.dumps({"run_id": run["id"], "state": run["state"], "status_url": f"{a.api}/runs/{run['id']}"}))


if __name__ == "__main__":
    main()
