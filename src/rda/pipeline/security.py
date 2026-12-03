"""Intake security checks: type vs content, size, empty, hash, repeat, malware, macros, embedded objects,
encryption, legacy .xls, and spreadsheet formula injection. Each rejection has a specific message."""

from __future__ import annotations

import csv
import hashlib
import io
import re
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from rda.core.config import Settings
from rda.core.errors import SecurityRejection, TransientError

REJECTION_MESSAGES: dict[str, str] = {
    "unsupported_type": "Unsupported file type '.{ext}'. Only .csv and .xlsx files are accepted.",
    "spoofed_type": "File content does not match its extension: the '.{ext}' file actually contains {detected}.",
    "oversize": "File is too large: {size_mb:.1f} MB exceeds the {limit_mb:g} MB limit for .{ext} files.",
    "empty_file": "File is empty (0 bytes).",
    "repeated_file": "This exact file (SHA-256 {sha_short}...) was already loaded for this dataset by run {run}.",
    "password_protected": "File is password-protected or encrypted, so it cannot be scanned or read.",
    "legacy_xls": "Legacy Excel (.xls) files are not supported. Save the file as .xlsx and upload it again.",
    "macro_enabled": "File contains macros (VBA). Macro-enabled workbooks are not accepted.",
    "malware_found": "Malware found ({signature}). The file was quarantined and not processed.",
    "embedded_object": "File contains embedded objects (OLE/ActiveX). Remove them and upload the file again.",
    "formula_injection": (
        "File contains {n} cell(s) starting with a formula character (=, +, -, @), first at "
        "row {row}, column '{col}'. Remove or escape these cells and upload again."
    ),
}

NEXT_ACTIONS: dict[str, str] = {
    "malware_found": "Do not open the file. Contact your security team; upload a clean copy if available.",
    "repeated_file": "No action needed if this file was already processed; otherwise upload the new increment.",
}

OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
ZIP_MAGIC = b"PK\x03\x04"
BINARY_SIGNATURES: list[tuple[bytes, str]] = [
    (b"%PDF", "a PDF document"),
    (b"MZ", "a Windows executable"),
    (b"\x89PNG", "a PNG image"),
    (b"GIF8", "a GIF image"),
    (b"\xff\xd8\xff", "a JPEG image"),
    (b"\x7fELF", "a Linux executable"),
    (b"Rar!", "a RAR archive"),
    (b"\x1f\x8b", "a gzip archive"),
    (b"7z\xbc\xaf", "a 7-Zip archive"),
]
DANGEROUS_FORMULA = re.compile(
    r"(?i)(\||\bcmd\b|webservice|hyperlink|importxml|importdata|call\(|exec|register\()"
)
SAFE_SIGNED_VALUE = re.compile(r"^[+-][\d\s().,%/:-]*$")


def reject(code: str, **kwargs: object) -> SecurityRejection:
    return SecurityRejection(code, REJECTION_MESSAGES[code].format(**kwargs), NEXT_ACTIONS.get(code))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ---- malware scanning ---------------------------------------------------------------------------------


@dataclass
class ScanResult:
    clean: bool
    signature: str | None
    engine_version: str


class MalwareScanner(Protocol):
    def scan(self, path: Path) -> ScanResult: ...


EICAR = rb"X5O!P%@AP[4\PZX54(P^)7CC)7}$EICAR-STANDARD-ANTIVIRUS-TEST-FILE!$H+H*"


class BuiltinScanner:
    """Development/test stand-in that only detects the EICAR test string. Never use in production."""

    def scan(self, path: Path) -> ScanResult:
        with open(path, "rb") as fh:
            data = fh.read()
        found = EICAR in data
        return ScanResult(not found, "Eicar-Test-Signature" if found else None, "builtin-eicar-only/1")


class ClamdScanner:
    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port

    def scan(self, path: Path) -> ScanResult:
        import clamd

        try:
            cd = clamd.ClamdNetworkSocket(host=self.host, port=self.port, timeout=120)
            version = str(cd.version()).strip()
            with open(path, "rb") as fh:
                result = cd.instream(fh)
        except (clamd.ConnectionError, OSError) as exc:
            raise TransientError(
                f"ClamAV is not reachable ({type(exc).__name__}); files are never accepted unscanned.",
                stage="secure",
                next_action="The scan is retried automatically.",
            ) from exc
        status, signature = result.get("stream", ("ERROR", "no result"))
        if status == "FOUND":
            return ScanResult(False, str(signature), version)
        if status != "OK":
            raise TransientError(f"ClamAV scan error: {signature}.", stage="secure")
        return ScanResult(True, None, version)


def get_scanner(settings: Settings) -> MalwareScanner:
    if settings.malware_scanner == "builtin":
        return BuiltinScanner()
    return ClamdScanner(settings.clamd_host, settings.clamd_port)


# ---- content checks ---------------------------------------------------------------------------------


def detect_content(head: bytes) -> str:
    """Return 'ole', 'zip', 'text' or a human description of a known binary type."""
    if head.startswith(OLE_MAGIC):
        return "ole"
    if head.startswith(ZIP_MAGIC):
        return "zip"
    for sig, desc in BINARY_SIGNATURES:
        if head.startswith(sig):
            return desc
    sample = head[:8192]
    if b"\x00" in sample and not sample.startswith((b"\xff\xfe", b"\xfe\xff")):
        return "binary data"
    return "text"


def ole_is_encrypted(path: Path) -> bool:
    data = path.read_bytes()[: 1 << 20]
    return "EncryptedPackage".encode("utf-16-le") in data or "EncryptionInfo".encode("utf-16-le") in data


def check_ooxml(path: Path) -> None:
    """The .xlsx must be a spreadsheet package without VBA or embedded objects."""
    try:
        with zipfile.ZipFile(path) as zf:
            names = zf.namelist()
            ctypes = (
                zf.read("[Content_Types].xml").decode("utf-8", "replace")
                if "[Content_Types].xml" in names
                else ""
            )
    except zipfile.BadZipFile as exc:
        raise reject("spoofed_type", ext="xlsx", detected="a damaged or non-Excel archive") from exc
    if "spreadsheetml" not in ctypes and not any(n.startswith("xl/") for n in names):
        raise reject("spoofed_type", ext="xlsx", detected="a ZIP archive that is not an Excel workbook")
    lowered = [n.lower() for n in names]
    if (
        any(n.endswith("vbaproject.bin") for n in lowered)
        or "macroenabled" in ctypes.lower()
        or "vbaproject" in ctypes.lower()
    ):
        raise reject("macro_enabled")
    if any("/embeddings/" in n or "activex" in n for n in lowered):
        raise reject("embedded_object")


def check_vba_with_oletools(path: Path) -> None:
    """Second opinion from oletools: any VBA/XLM macro found anywhere in the file rejects it."""
    try:
        from oletools.olevba import VBA_Parser
    except ImportError:  # pragma: no cover
        return
    try:
        parser = VBA_Parser(str(path))
        try:
            if parser.detect_vba_macros() or getattr(parser, "detect_xlm_macros", lambda: False)():
                raise reject("macro_enabled")
        finally:
            parser.close()
    except SecurityRejection:
        raise
    except Exception:  # noqa: S110 - parse errors are not evidence of macros; other checks still apply
        pass


def is_injection(value: str) -> bool:
    v = value.lstrip(" \t\r\n")
    if not v:
        return False
    first = v[0]
    if first in "=@":
        return len(v) > 1
    if first in "+-":
        return not SAFE_SIGNED_VALUE.match(v)
    return False


def find_injection_csv(
    path: Path, encoding: str = "utf-8", delimiter: str | None = None, limit: int = 10
) -> tuple[int, int, str]:
    """Return (count, first_row, first_column) of formula-injection cells in a CSV (count 0 = clean)."""
    from rda.pipeline.connectors.csv_reader import detect_delimiter, detect_encoding

    with open(path, "rb") as fh:
        head = fh.read(65536)
    enc = detect_encoding(head) if encoding == "auto" else encoding
    delim = delimiter or detect_delimiter(head.decode(enc, errors="replace"))
    count, first_row, first_col = 0, 0, ""
    header: list[str] = []
    with open(path, encoding=enc, errors="replace", newline="") as fh:
        for i, row in enumerate(csv.reader(fh, delimiter=delim), start=1):
            if i == 1:
                header = row
            for j, cell in enumerate(row):
                if is_injection(cell):
                    count += 1
                    if count == 1:
                        first_row = i
                        first_col = header[j] if j < len(header) and i > 1 else f"column {j + 1}"
    return count, first_row, first_col


def find_injection_xlsx(path: Path) -> tuple[int, int, str]:
    """Text cells starting with formula characters, and stored formulas that call out (DDE/web functions)."""
    import openpyxl

    wb = openpyxl.load_workbook(path, read_only=True, data_only=False)
    count, first_row, first_col = 0, 0, ""
    try:
        for ws in wb.worksheets:
            header: list[str] = []
            for i, row in enumerate(ws.iter_rows(), start=1):
                cells = list(row)
                if i == 1:
                    header = [str(c.value) if c.value is not None else "" for c in cells]
                for j, cell in enumerate(cells):
                    v = cell.value
                    if not isinstance(v, str):
                        continue
                    is_formula = getattr(cell, "data_type", None) == "f"
                    bad = DANGEROUS_FORMULA.search(v) if is_formula else is_injection(v)
                    if bad:
                        count += 1
                        if count == 1:
                            first_row = i
                            first_col = header[j] if j < len(header) and i > 1 else f"column {j + 1}"
    finally:
        wb.close()
    return count, first_row, first_col


def text_injection_count(values: list[str | None]) -> int:
    return sum(1 for v in values if isinstance(v, str) and is_injection(v))


def _formula_injection_check(path: Path, ext: str) -> None:
    n, row, col = find_injection_csv(path, encoding="auto") if ext == "csv" else find_injection_xlsx(path)
    if n:
        raise reject("formula_injection", n=n, row=row, col=col)


@dataclass
class IntakeReport:
    sha256: str
    size: int
    detected: str
    malware_engine: str


def run_intake_checks(
    path: Path,
    ext: str,
    settings: Settings,
    *,
    previous_run_for_hash: Callable[[str], str | None],
    scanner: MalwareScanner | None = None,
    declared_size: int | None = None,
) -> IntakeReport:
    """Run all intake checks in order. Raises SecurityRejection with the specific message."""
    limits = settings.tunables.limits
    size = max(path.stat().st_size, declared_size or 0)  # uploads beyond the cap are stored truncated
    ext = ext.lower().lstrip(".")
    if size == 0:
        raise reject("empty_file")
    with open(path, "rb") as fh:
        head = fh.read(65536)
    detected = detect_content(head)
    if ext == "xls":
        raise (
            reject("password_protected")
            if detected == "ole" and ole_is_encrypted(path)
            else reject("legacy_xls")
        )
    if ext in ("xlsm", "xltm", "xlam"):
        raise reject("macro_enabled")
    if ext not in limits.allowed_extensions:
        raise reject("unsupported_type", ext=ext)
    limit_mb = limits.max_csv_mb if ext == "csv" else limits.max_excel_mb
    if size > limit_mb * 1024 * 1024:
        raise reject("oversize", size_mb=size / 1024 / 1024, limit_mb=limit_mb, ext=ext)
    sha = sha256_file(path)
    previous = previous_run_for_hash(sha)
    if previous:
        raise reject("repeated_file", sha_short=sha[:12], run=previous)
    if ext == "csv":
        if detected == "ole":
            raise (
                reject("password_protected")
                if ole_is_encrypted(path)
                else reject("spoofed_type", ext=ext, detected="an Excel workbook")
            )
        if detected == "zip":
            raise reject("spoofed_type", ext=ext, detected="a ZIP archive (for example an .xlsx workbook)")
        if detected != "text":
            raise reject("spoofed_type", ext=ext, detected=detected)
        if text_is_blank(head, size):
            raise reject("empty_file")
    else:  # xlsx
        if detected == "ole":
            raise reject("password_protected") if ole_is_encrypted(path) else reject("legacy_xls")
        if detected != "zip":
            raise reject("spoofed_type", ext=ext, detected="text" if detected == "text" else detected)
    scan = (scanner or get_scanner(settings)).scan(path)
    if not scan.clean:
        rejection = reject("malware_found", signature=scan.signature)
        rejection.malware_engine = scan.engine_version
        raise rejection
    if ext == "xlsx":
        check_ooxml(path)
        check_vba_with_oletools(path)
    _formula_injection_check(path, ext)
    return IntakeReport(sha256=sha, size=size, detected=detected, malware_engine=scan.engine_version)


def text_is_blank(head: bytes, size: int) -> bool:
    if size > len(head):
        return False
    try:
        text = head.decode("utf-8-sig", errors="replace")
    except Exception:  # pragma: no cover
        return False
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    return len(rows) == 0
