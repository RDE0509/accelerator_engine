"""Standards (ISO 8601, ISO 4217, ISO 3166, E.164, separators) and area units."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from rda.pipeline.engine import standards, units


@pytest.mark.parametrize(
    ("text", "order", "expected"),
    [
        ("2024-03-05", "DMY", date(2024, 3, 5)),
        ("2024-03-05T10:00:00Z", "DMY", date(2024, 3, 5)),
        ("05/03/2024", "DMY", date(2024, 3, 5)),
        ("05/03/2024", "MDY", date(2024, 5, 3)),
        ("13/03/2024", "MDY", date(2024, 3, 13)),  # only valid day-first
        ("05-Mar-2024", "DMY", date(2024, 3, 5)),
        ("March 5, 2024", "DMY", date(2024, 3, 5)),
        ("2024/03/05", "DMY", date(2024, 3, 5)),
        ("45356", "DMY", date(2024, 3, 5)),  # Excel serial
    ],
)
def test_date_parsing(text: str, order: str, expected: date) -> None:
    assert standards.parse_date(text, order) == expected


@pytest.mark.parametrize("bad", ["31/02/2024", "not a date", "2024-13-01", ""])
def test_invalid_dates_are_null(bad: str) -> None:
    assert standards.parse_date(bad) is None


def test_detect_date_order() -> None:
    assert standards.detect_date_order(pl.Series(["13/01/2024", "02/01/2024"])) == "DMY"
    assert standards.detect_date_order(pl.Series(["01/13/2024", "01/02/2024"])) == "MDY"
    assert standards.detect_date_order(pl.Series(["01/02/2024"])) is None


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1,234.56", 1234.56),
        ("1.234,56", 1234.56),
        ("1 234", 1234.0),
        ("(500)", -500.0),
        ("12,5", 12.5),
        ("$350,000", 350000.0),
        ("AED 1,200,000", 1200000.0),
        ("abc", None),
    ],
)
def test_number_parsing(text: str, expected: float | None) -> None:
    got = pl.DataFrame({"v": [text]}).select(standards.number_expr("v")).item()
    assert got == expected


def test_separator_convention() -> None:
    conv = standards.separator_convention(pl.Series(["1.234,56", "2.000,00", "1,000.50"]))
    assert conv == {"comma_decimal": 2, "dot_decimal": 1}


@pytest.mark.parametrize(
    ("value", "country", "expected"),
    [
        ("+44 7700 900123", None, "+447700900123"),
        ("0044 7700 900123", None, "+447700900123"),
        ("07700 900123", "GB", "+447700900123"),
        ("(555) 010-1234", "US", "+15550101234"),
        ("12", "GB", None),
        ("call me", None, None),
    ],
)
def test_e164(value: str, country: str | None, expected: str | None) -> None:
    assert standards.normalise_phone(value, country) == expected


def test_currency_and_country_codes() -> None:
    df = pl.DataFrame({"c": ["usd", "€", "XYZ", None], "k": ["uk", "AE", "Narnia", "in"]})
    out = df.select(standards.currency_code_expr("c").alias("c"), standards.country_code_expr("k").alias("k"))
    assert out["c"].to_list() == ["USD", "EUR", None, None]
    assert out["k"].to_list() == ["GB", "AE", None, "IN"]
    assert "AED" in standards.ISO_4217 and "INR" in standards.ISO_4217
    assert len(standards.ISO_3166_ALPHA2) >= 249


def test_currency_from_text() -> None:
    df = pl.DataFrame({"v": ["$350,000", "AED 1,200", "₹20,000", "1000"]})
    assert df.select(standards.currency_from_text_expr("v"))["v"].to_list() == ["USD", "AED", "INR", None]


def test_area_conversion() -> None:
    assert units.convert_value(10.7639104167, "sqft", "sqm") == pytest.approx(1.0)
    assert units.convert_value(1.0, "sqm", "sqft") == pytest.approx(10.7639, rel=1e-4)
    assert units.convert_value(5.0, "sqm", "sqm") == 5.0


@pytest.mark.parametrize(
    ("header", "unit"),
    [
        ("Carpet Area (sq ft)", "sqft"),
        ("Area sqm", "sqm"),
        ("GFA (m2)", "sqm"),
        ("NLA_sqft", "sqft"),
        ("Area", None),
    ],
)
def test_unit_from_header(header: str, unit: str | None) -> None:
    assert units.unit_from_header(header) == unit


def test_detect_mixed_units_from_values() -> None:
    det = units.detect_area_unit(pl.Series(["1,200 sq ft", "110 sqm", "95 m2"]), "Area", convention="sqm")
    assert det.mixed and det.value_units == {"sqft": 1, "sqm": 2} and det.method == "value_suffix"


def test_detect_units_from_unit_column_and_magnitude() -> None:
    det = units.detect_area_unit(
        pl.Series(["1200", "95"]), "Area", convention="sqm", unit_column=pl.Series(["Sq.Ft", "m2"])
    )
    assert det.mixed and det.unit_column_units == {"sqft": 1, "sqm": 1}
    det2 = units.detect_area_unit(pl.Series(["1200", "1500", "900"]), "Area", convention="sqm")
    assert det2.magnitude_guess == "sqft" and det2.method == "magnitude" and not det2.mixed
