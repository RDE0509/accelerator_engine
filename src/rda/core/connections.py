"""Encrypted connection store. Datasets refer to a connection by name; credentials never leave this module.

Backends:
- file: a Fernet-encrypted JSON file (key from RDA_CONNECTION_STORE_KEY), for local deployment.
- airflow: Airflow Connections through its REST API (Airflow encrypts them with its Fernet key).
"""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import dataclass
from typing import Protocol

import httpx
from cryptography.fernet import Fernet, InvalidToken

from rda.core.config import Settings, get_settings
from rda.core.errors import ConfigError, PermissionFailure


@dataclass(frozen=True)
class ConnectionSecret:
    name: str
    kind: str
    host: str | None
    port: int | None
    database: str | None
    username: str | None
    password: str | None
    extra: dict[str, str] | None = None

    def sqlalchemy_url(self) -> str:
        from sqlalchemy.engine import URL

        if self.kind == "sqlite":
            return f"sqlite:///{self.database}"
        if self.kind == "postgresql":
            return URL.create(
                "postgresql+psycopg",
                username=self.username,
                password=self.password,
                host=self.host,
                port=self.port,
                database=self.database,
                query=self.extra or {},
            ).render_as_string(hide_password=False)
        raise ConfigError(
            f"Unsupported connection kind '{self.kind}'.",
            next_action="Use postgresql (reference) or add an adapter.",
        )

    def __repr__(self) -> str:  # never print credentials
        return f"ConnectionSecret(name={self.name!r}, kind={self.kind!r}, host={self.host!r})"


class ConnectionStore(Protocol):
    def put(self, secret: ConnectionSecret) -> None: ...
    def get(self, name: str) -> ConnectionSecret: ...
    def delete(self, name: str) -> None: ...


def _fernet_key(raw: str) -> bytes:
    """Accept a Fernet key, or derive one from any passphrase."""
    try:
        Fernet(raw.encode())
        return raw.encode()
    except (ValueError, TypeError):
        return base64.urlsafe_b64encode(hashlib.sha256(raw.encode()).digest())


class FileConnectionStore:
    def __init__(self, settings: Settings) -> None:
        key = settings.connection_store_key.get_secret_value() if settings.connection_store_key else None
        key = key or settings.read_secret("RDA_CONNECTION_STORE_KEY")
        if not key:
            raise ConfigError(
                "No connection store key configured.",
                next_action="Set RDA_CONNECTION_STORE_KEY in the environment or secrets file.",
            )
        self.fernet = Fernet(_fernet_key(key))
        self.path = settings.connection_store_file

    def _load(self) -> dict[str, dict[str, object]]:
        if not self.path.exists():
            return {}
        try:
            data: dict[str, dict[str, object]] = json.loads(self.fernet.decrypt(self.path.read_bytes()))
            return data
        except InvalidToken as exc:
            raise PermissionFailure("Connection store cannot be decrypted with the configured key.") from exc

    def _save(self, data: dict[str, dict[str, object]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_bytes(self.fernet.encrypt(json.dumps(data).encode()))

    def put(self, secret: ConnectionSecret) -> None:
        data = self._load()
        data[secret.name] = secret.__dict__.copy()
        self._save(data)

    def get(self, name: str) -> ConnectionSecret:
        data = self._load()
        if name not in data:
            raise ConfigError(
                f"Connection '{name}' is not registered.",
                next_action="Ask an Admin to register the connection.",
            )
        return ConnectionSecret(**data[name])  # type: ignore[arg-type]

    def delete(self, name: str) -> None:
        data = self._load()
        data.pop(name, None)
        self._save(data)


class AirflowConnectionStore:
    def __init__(self, settings: Settings) -> None:
        self.base = settings.airflow_api_url.rstrip("/")
        self.auth = (settings.airflow_user, settings.airflow_password.get_secret_value())

    def put(self, secret: ConnectionSecret) -> None:
        body = {
            "connection_id": f"rda_{secret.name}",
            "conn_type": "postgres" if secret.kind == "postgresql" else secret.kind,
            "host": secret.host,
            "port": secret.port,
            "schema": secret.database,
            "login": secret.username,
            "password": secret.password,
            "extra": json.dumps(secret.extra or {}),
        }
        with httpx.Client(auth=self.auth, timeout=30) as client:
            resp = client.post(f"{self.base}/connections", json=body)
            if resp.status_code == 409:
                resp = client.patch(f"{self.base}/connections/rda_{secret.name}", json=body)
            resp.raise_for_status()

    def get(self, name: str) -> ConnectionSecret:
        with httpx.Client(auth=self.auth, timeout=30) as client:
            resp = client.get(f"{self.base}/connections/rda_{name}")
            if resp.status_code == 404:
                raise ConfigError(f"Connection '{name}' is not registered.")
            resp.raise_for_status()
            c = resp.json()
        # Airflow's REST API does not return passwords; tasks running inside Airflow use BaseHook instead.
        password = None
        try:
            from airflow.hooks.base import BaseHook

            password = BaseHook.get_connection(f"rda_{name}").password
        except Exception:  # noqa: S110  # outside Airflow
            pass
        return ConnectionSecret(
            name=name,
            kind="postgresql" if c.get("conn_type") == "postgres" else c.get("conn_type"),
            host=c.get("host"),
            port=c.get("port"),
            database=c.get("schema"),
            username=c.get("login"),
            password=password,
        )

    def delete(self, name: str) -> None:
        with httpx.Client(auth=self.auth, timeout=30) as client:
            client.delete(f"{self.base}/connections/rda_{name}")


def get_connection_store(settings: Settings | None = None) -> ConnectionStore:
    settings = settings or get_settings()
    if settings.connection_store == "airflow":
        return AirflowConnectionStore(settings)
    return FileConnectionStore(settings)
