"""Intake security: every rejection has a specific, tested message."""

from __future__ import annotations

from pathlib import Path

import pytest

from rda.core.errors import SecurityRejection
from rda.pipeline.security import (
    REJECTION_MESSAGES,
    BuiltinScanner,
    is_injection,
    run_intake_checks,
)
from tests.conftest import make_settings


def check(path: Path, ext: str, tmp_path: Path, previous: str | None = None, **tun: object) -> None:
    settings = make_settings(tmp_path)
    if tun:
        settings = settings.with_tunables(tun)
    run_intake_checks(
        path, ext, settings, previous_run_for_hash=lambda _sha: previous, scanner=BuiltinScanner()
    )


def rejection(path: Path, ext: str, tmp_path: Path, **kw: object) -> SecurityRejection:
    with pytest.raises(SecurityRejection) as exc:
        check(path, ext, tmp_path, **kw)  # type: ignore[arg-type]
    return exc.value


CASES = {
    "hostile/eicar.csv": ("csv", "malware_found", "Malware found (Eicar"),
    "hostile/spoofed.csv": ("csv", "spoofed_type", "actually contains a PNG image"),
    "hostile/workbook_named.csv": ("csv", "spoofed_type", "ZIP archive"),
    "hostile/text_named.xlsx": ("xlsx", "spoofed_type", "actually contains text"),
    "hostile/password_protected.xlsx": ("xlsx", "password_protected", "password-protected"),
    "hostile/legacy.xls": ("xls", "legacy_xls", "Legacy Excel (.xls)"),
    "hostile/empty.csv": ("csv", "empty_file", "File is empty"),
    "hostile/notes.pdf": ("pdf", "unsupported_type", "Unsupported file type '.pdf'"),
    "hostile/embedded_object.xlsx": ("xlsx", "embedded_object", "embedded objects"),
    "hostile/macro.xlsm": ("xlsm", "macro_enabled", "macros (VBA)"),
    "unit_inventory/hostile_2.xlsx": ("xlsx", "macro_enabled", "macros (VBA)"),
    "unit_inventory/hostile_1.csv": ("csv", "formula_injection", "formula character"),
    "bookings/hostile_1.csv": ("csv", "formula_injection", "first at row"),
}


@pytest.mark.parametrize("name", sorted(CASES))
def test_hostile_files_rejected_with_specific_message(name: str, synthetic: Path, tmp_path: Path) -> None:
    ext, code, text = CASES[name]
    rej = rejection(synthetic / name, ext, tmp_path)
    assert rej.code == code
    assert text in rej.cause
    assert "Next action" in rej.message


def test_oversize(synthetic: Path, tmp_path: Path) -> None:
    rej = rejection(synthetic / "unit_inventory" / "clean.csv", "csv", tmp_path, limits={"max_csv_mb": 0.001})
    assert rej.code == "oversize" and "exceeds the 0.001 MB limit for .csv files" in rej.cause


def test_repeated_file(synthetic: Path, tmp_path: Path) -> None:
    rej = rejection(synthetic / "unit_inventory" / "clean.csv", "csv", tmp_path, previous="run123")
    assert rej.code == "repeated_file" and "already loaded for this dataset by run run123" in rej.cause


def test_all_rejection_codes_have_messages() -> None:
    assert set(REJECTION_MESSAGES) == {
        "unsupported_type",
        "spoofed_type",
        "oversize",
        "empty_file",
        "repeated_file",
        "password_protected",
        "legacy_xls",
        "macro_enabled",
        "malware_found",
        "embedded_object",
        "formula_injection",
    }


@pytest.mark.parametrize(
    "name",
    [
        "unit_inventory/clean.csv",
        "unit_inventory/messy_2.xlsx",
        "rent_roll/messy_1.csv",
        "bookings/messy_3.csv",
    ],
)
def test_clean_and_messy_files_pass(name: str, synthetic: Path, tmp_path: Path) -> None:
    check(synthetic / name, name.rsplit(".", 1)[1], tmp_path)


@pytest.mark.parametrize(
    ("value", "bad"),
    [
        ("=1+1", True),
        ("@SUM(A1)", True),
        ("+cmd|'/C calc'!A0", True),
        ("-2+3+cmd|' /C calc'!A0", True),
        ("\t=HYPERLINK()", True),
        ("-500", False),
        ("-1,250.50", False),
        ("+44 7700 900123", False),
        ("-", False),
        ("plain text", False),
        ("", False),
        ("=", False),
        ("2024-01-01", False),
    ],
)
def test_is_injection(value: str, bad: bool) -> None:
    assert is_injection(value) is bad
