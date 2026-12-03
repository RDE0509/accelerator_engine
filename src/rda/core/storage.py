"""Object storage for the four zones (raw, staging, quarantine, reports).

S3Store talks to MinIO with server-side encryption. LocalStore keeps the same layout on disk for dev and tests.
Keys follow CLAUDE.md: {company}/{dataset}/{run_id}/...
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal, Protocol

from rda.core.config import Settings, get_settings
from rda.core.errors import TransientError

Zone = Literal["raw", "staging", "quarantine", "reports"]
ZONES: tuple[Zone, ...] = ("raw", "staging", "quarantine", "reports")


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: int
    modified: datetime


def run_prefix(company: str, dataset: str, run_id: str) -> str:
    return f"{company}/{dataset}/{run_id}"


class ObjectStore(Protocol):
    def put_bytes(self, zone: Zone, key: str, data: bytes) -> None: ...
    def put_file(self, zone: Zone, key: str, path: Path) -> None: ...
    def get_bytes(self, zone: Zone, key: str) -> bytes: ...
    def exists(self, zone: Zone, key: str) -> bool: ...
    def list(self, zone: Zone, prefix: str) -> list[ObjectInfo]: ...
    def delete_prefix(self, zone: Zone, prefix: str) -> int: ...
    def local_copy(self, zone: Zone, key: str) -> Any: ...  # context manager yielding Path
    def writable_path(self, zone: Zone, key: str) -> Any: ...  # context manager yielding Path


class LocalStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        for zone in ZONES:
            (root / zone).mkdir(parents=True, exist_ok=True)

    def _path(self, zone: Zone, key: str) -> Path:
        path = (self.root / zone / key).resolve()
        if not str(path).startswith(str((self.root / zone).resolve())):
            raise ValueError("object key escapes the zone")
        return path

    def put_bytes(self, zone: Zone, key: str, data: bytes) -> None:
        path = self._path(zone, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def put_file(self, zone: Zone, key: str, path: Path) -> None:
        dest = self._path(zone, key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if path.resolve() != dest:
            shutil.copyfile(path, dest)

    def get_bytes(self, zone: Zone, key: str) -> bytes:
        return self._path(zone, key).read_bytes()

    def exists(self, zone: Zone, key: str) -> bool:
        return self._path(zone, key).exists()

    def list(self, zone: Zone, prefix: str) -> list[ObjectInfo]:
        base = self.root / zone
        start = base / prefix if prefix else base
        if not start.exists():
            return []
        files = [start] if start.is_file() else [p for p in start.rglob("*") if p.is_file()]
        return [
            ObjectInfo(
                key=p.relative_to(base).as_posix(),
                size=p.stat().st_size,
                modified=datetime.fromtimestamp(p.stat().st_mtime, UTC),
            )
            for p in files
        ]

    def delete_prefix(self, zone: Zone, prefix: str) -> int:
        objs = self.list(zone, prefix)
        for obj in objs:
            self._path(zone, obj.key).unlink(missing_ok=True)
        target = self.root / zone / prefix
        if prefix and target.is_dir():
            shutil.rmtree(target, ignore_errors=True)
        return len(objs)

    @contextmanager
    def local_copy(self, zone: Zone, key: str) -> Iterator[Path]:
        yield self._path(zone, key)

    @contextmanager
    def writable_path(self, zone: Zone, key: str) -> Iterator[Path]:
        path = self._path(zone, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        yield path


class S3Store:
    """MinIO / S3-compatible store. Buckets are named after zones. SSE-S3 on every write."""

    def __init__(self, settings: Settings) -> None:
        import boto3
        from botocore.config import Config

        self.sse = settings.s3_server_side_encryption
        self.client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=settings.s3_access_key.get_secret_value() if settings.s3_access_key else None,
            aws_secret_access_key=settings.s3_secret_key.get_secret_value()
            if settings.s3_secret_key
            else None,
            region_name=settings.s3_region,
            config=Config(retries={"max_attempts": 3, "mode": "standard"}, s3={"addressing_style": "path"}),
        )
        self.work_dir = settings.work_dir

    def _extra(self) -> dict[str, str]:
        return {"ServerSideEncryption": "AES256"} if self.sse else {}

    def _guard(self, exc: Exception) -> Exception:
        from rda.core.retry import is_transient

        if is_transient(exc):
            return TransientError(
                f"Object storage unavailable: {type(exc).__name__}.",
                next_action="The run is retried automatically.",
            )
        return exc

    def put_bytes(self, zone: Zone, key: str, data: bytes) -> None:
        try:
            self.client.put_object(Bucket=zone, Key=key, Body=data, **self._extra())  # type: ignore[arg-type]
        except Exception as exc:
            raise self._guard(exc) from exc

    def put_file(self, zone: Zone, key: str, path: Path) -> None:
        try:
            self.client.upload_file(str(path), zone, key, ExtraArgs=self._extra())
        except Exception as exc:
            raise self._guard(exc) from exc

    def get_bytes(self, zone: Zone, key: str) -> bytes:
        try:
            body: bytes = self.client.get_object(Bucket=zone, Key=key)["Body"].read()
            return body
        except Exception as exc:
            raise self._guard(exc) from exc

    def exists(self, zone: Zone, key: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.client.head_object(Bucket=zone, Key=key)
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise self._guard(exc) from exc

    def list(self, zone: Zone, prefix: str) -> list[ObjectInfo]:
        out: list[ObjectInfo] = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=zone, Prefix=prefix):
            for obj in page.get("Contents", []):
                out.append(ObjectInfo(key=obj["Key"], size=int(obj["Size"]), modified=obj["LastModified"]))
        return out

    def delete_prefix(self, zone: Zone, prefix: str) -> int:
        objs = self.list(zone, prefix)
        for i in range(0, len(objs), 1000):
            chunk = [{"Key": o.key} for o in objs[i : i + 1000]]
            self.client.delete_objects(Bucket=zone, Delete={"Objects": chunk})  # type: ignore[typeddict-item]
        return len(objs)

    @contextmanager
    def local_copy(self, zone: Zone, key: str) -> Iterator[Path]:
        self.work_dir.mkdir(parents=True, exist_ok=True)
        tmpdir = Path(tempfile.mkdtemp(dir=self.work_dir))
        path = tmpdir / Path(key).name
        try:
            self.client.download_file(zone, key, str(path))
            yield path
        except Exception as exc:
            raise self._guard(exc) from exc
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    @contextmanager
    def writable_path(self, zone: Zone, key: str) -> Iterator[Path]:
        self.work_dir.mkdir(parents=True, exist_ok=True)
        tmpdir = Path(tempfile.mkdtemp(dir=self.work_dir))
        path = tmpdir / Path(key).name
        try:
            yield path
            if path.exists():
                self.put_file(zone, key, path)
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)


@lru_cache(maxsize=4)
def _store_for(backend: str, root: str, endpoint: str | None) -> ObjectStore:
    settings = get_settings()
    if backend == "s3":
        return S3Store(settings)
    return LocalStore(Path(root))


def get_store() -> ObjectStore:
    s = get_settings()
    return _store_for(s.storage_backend, str(s.local_storage_root), s.s3_endpoint_url)
