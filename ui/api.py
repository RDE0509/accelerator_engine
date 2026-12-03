"""Thin client for the RDA REST API. The UI holds no data and no secrets of its own: every action goes through
the API with the logged-in user's token, so roles, separation of duties and audit apply exactly as in the API."""

from __future__ import annotations

import os
from typing import Any

import httpx

API_URL = os.environ.get("RDA_UI_API_URL", "http://localhost:8000").rstrip("/")
AIRFLOW_URL = os.environ.get("RDA_UI_AIRFLOW_URL", "http://localhost:8080").rstrip("/")
OPENMETADATA_URL = os.environ.get("RDA_UI_OPENMETADATA_URL", "").rstrip("/")  # empty = overlay not running
MINIO_URL = os.environ.get("RDA_UI_MINIO_URL", "http://localhost:9001").rstrip("/")
PUBLIC_API_URL = os.environ.get("RDA_UI_PUBLIC_API_URL", "http://localhost:8000").rstrip("/")


class ApiError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _detail(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return resp.text[:500] or resp.reason_phrase
    detail = body.get("detail", body) if isinstance(body, dict) else body
    if isinstance(detail, list):  # FastAPI validation errors
        return "; ".join(f"{'.'.join(str(x) for x in d.get('loc', [])[1:])}: {d.get('msg')}" for d in detail)
    return str(detail)


class Api:
    def __init__(self, token: str | None = None) -> None:
        self.token = token
        self.http = httpx.Client(base_url=API_URL, timeout=120)

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"} if self.token else {}

    def _check(self, resp: httpx.Response) -> httpx.Response:
        if resp.status_code >= 400:
            raise ApiError(resp.status_code, _detail(resp))
        return resp

    # ---- auth ---------------------------------------------------------------------------------------------
    def login(self, username: str, password: str) -> str:
        resp = self._check(self.http.post("/auth/token", data={"username": username, "password": password}))
        self.token = str(resp.json()["access_token"])
        return self.token

    # ---- generic ------------------------------------------------------------------------------------------
    def get(self, path: str, **params: Any) -> Any:
        clean = {k: v for k, v in params.items() if v not in (None, "")}
        return self._check(self.http.get(path, params=clean, headers=self._headers())).json()

    def get_bytes(self, path: str) -> bytes:
        return self._check(self.http.get(path, headers=self._headers())).content

    def post(self, path: str, json: Any = None, files: Any = None) -> Any:
        resp = self._check(self.http.post(path, json=json, files=files, headers=self._headers()))
        return resp.json() if resp.content else None

    def health(self) -> bool:
        try:
            return self.http.get("/health", timeout=3).status_code == 200
        except httpx.HTTPError:
            return False
