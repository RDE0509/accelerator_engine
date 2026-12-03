"""Lets the Streamlit pages under test call the in-process API (FastAPI TestClient) instead of HTTP."""

from __future__ import annotations

from typing import Any

CLIENT: Any = None  # set by the test: a fastapi.testclient.TestClient


def init(self: Any, token: str | None = None) -> None:
    self.token = token
    self.http = CLIENT
