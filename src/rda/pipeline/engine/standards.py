"""Globally accepted standards, applied by default and overridable per dataset.

- Dates: ISO 8601 storage; parsing of common day-first / month-first / named-month / Excel-serial forms.
- Currencies: ISO 4217. Countries: ISO 3166-1 alpha-2. Phones: E.164 storage.
- Numbers: decimal and thousands separator handling (1,234.56 and 1.234,56).
"""

from __future__ import annotations

import re
from datetime import date, timedelta

import polars as pl

# ISO 4217 active currency codes.
ISO_4217: frozenset[str] = frozenset(
    """
AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BRL BSD BTN BWP BYN BZD CAD
CDF CHF CLP CNY COP CRC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ
GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR
LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN
PGK PHP PKR PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SOS SRD SSP STN SVC SYP SZL THB
TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS VES VND VUV WST XAF XCD XOF XPF YER ZAR ZMW ZWG
""".split()  # noqa: SIM905
)

# ISO 3166-1 alpha-2 country codes.
ISO_3166_ALPHA2: frozenset[str] = frozenset(
    """
AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN BO BQ BR BS BT BV BW
BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI
FJ FK FM FO FR GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM IN
IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME
MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF
PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV
SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS YE
YT ZA ZM ZW
""".split()  # noqa: SIM905
)

# Common country-name aliases -> alpha-2 (extend in vocab if needed).
COUNTRY_ALIASES: dict[str, str] = {
    "UK": "GB",
    "UNITED KINGDOM": "GB",
    "GREAT BRITAIN": "GB",
    "ENGLAND": "GB",
    "USA": "US",
    "U.S.": "US",
    "UNITED STATES": "US",
    "UNITED STATES OF AMERICA": "US",
    "UAE": "AE",
    "UNITED ARAB EMIRATES": "AE",
    "INDIA": "IN",
    "GERMANY": "DE",
    "FRANCE": "FR",
    "SPAIN": "ES",
    "ITALY": "IT",
    "NETHERLANDS": "NL",
    "SINGAPORE": "SG",
    "AUSTRALIA": "AU",
    "CANADA": "CA",
    "SAUDI ARABIA": "SA",
    "QATAR": "QA",
    "IRELAND": "IE",
    "JAPAN": "JP",
    "CHINA": "CN",
    "SOUTH AFRICA": "ZA",
    "BRAZIL": "BR",
    "MEXICO": "MX",
}

# Country calling codes used to complete national phone numbers (E.164).
CALLING_CODES: dict[str, str] = {
    "US": "1",
    "CA": "1",
    "GB": "44",
    "IE": "353",
    "IN": "91",
    "AE": "971",
    "SA": "966",
    "QA": "974",
    "DE": "49",
    "FR": "33",
    "ES": "34",
    "IT": "39",
    "NL": "31",
    "SG": "65",
    "AU": "61",
    "JP": "81",
    "CN": "86",
    "ZA": "27",
    "BR": "55",
    "MX": "52",
}

CURRENCY_SYMBOLS: dict[str, str] = {
    "$": "USD",
    "US$": "USD",
    "€": "EUR",
    "£": "GBP",
    "₹": "INR",
    "Rs": "INR",
    "Rs.": "INR",
    "¥": "JPY",
    "د.إ": "AED",
    "S$": "SGD",
    "A$": "AUD",
    "C$": "CAD",
    "R$": "BRL",
    "﷼": "SAR",
}

# ---- dates ----------------------------------------------------------------------------------------

ISO_FORMATS = ["%Y-%m-%d", "%Y/%m/%d", "%Y.%m.%d", "%Y%m%d"]
DMY_FORMATS = ["%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y", "%d/%m/%y", "%d-%m-%y"]
MDY_FORMATS = ["%m/%d/%Y", "%m-%d-%Y", "%m.%d.%Y", "%m/%d/%y", "%m-%d-%y"]
NAMED_FORMATS = ["%d-%b-%Y", "%d %b %Y", "%d %B %Y", "%b %d %Y", "%B %d %Y", "%d-%b-%y"]

DATE_FORMAT_PATTERNS: list[tuple[str, str]] = [
    ("iso", r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$"),
    ("ymd_slash", r"^\d{4}[/.]\d{1,2}[/.]\d{1,2}$"),
    ("compact", r"^\d{8}$"),
    ("dmy_or_mdy", r"^\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}$"),
    ("named_month", r"^(\d{1,2}[ -][A-Za-z]{3,9}[ -]\d{2,4}|[A-Za-z]{3,9} \d{1,2},? \d{4})$"),
    ("excel_serial", r"^\d{5}(\.0+)?$"),
]
EXCEL_EPOCH = date(1899, 12, 30)


def classify_date_format(value: str) -> str | None:
    v = value.strip()
    for label, pattern in DATE_FORMAT_PATTERNS:
        if re.match(pattern, v):
            return label
    return None


def detect_date_order(values: pl.Series) -> str | None:
    """Return 'DMY' or 'MDY' when unambiguous evidence exists in d/m/y-style values, else None."""
    s = values.drop_nulls().cast(pl.String).str.strip_chars()
    parts = s.str.extract_groups(r"^(\d{1,2})[/.-](\d{1,2})[/.-]\d{2,4}$")
    first = parts.struct.field("1").cast(pl.Int32, strict=False)
    second = parts.struct.field("2").cast(pl.Int32, strict=False)
    dmy_evidence = int(((first > 12) & (second <= 12)).sum() or 0)
    mdy_evidence = int(((second > 12) & (first <= 12)).sum() or 0)
    if dmy_evidence > mdy_evidence:
        return "DMY"
    if mdy_evidence > dmy_evidence:
        return "MDY"
    return None


def date_expr(col: str | pl.Expr, order: str = "DMY") -> pl.Expr:
    """Vectorised parse of mixed date strings to pl.Date. Unparseable values become null."""
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars()
    iso_dt = e.str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False).alias("_iso")
    attempts: list[pl.Expr] = [iso_dt]
    ordered = (DMY_FORMATS + MDY_FORMATS) if order == "DMY" else (MDY_FORMATS + DMY_FORMATS)
    for fmt in ISO_FORMATS[1:] + ordered + NAMED_FORMATS:
        attempts.append(e.str.replace(",", "").str.to_date(fmt, strict=False))
    serial = e.cast(pl.Float64, strict=False)
    excel = (
        pl.when(serial.is_between(20000, 80000))
        .then(pl.lit(EXCEL_EPOCH) + pl.duration(days=serial.cast(pl.Int64, strict=False)))
        .otherwise(None)
        .cast(pl.Date)
    )
    attempts.append(excel)
    return pl.coalesce(attempts)


def parse_date(value: str, order: str = "DMY") -> date | None:
    out = pl.DataFrame({"v": [value]}).select(date_expr("v", order)).item()
    return out if isinstance(out, date) else None


def excel_serial_to_date(serial: float) -> date:
    return EXCEL_EPOCH + timedelta(days=int(serial))


# ---- numbers --------------------------------------------------------------------------------------

_COMMA_DECIMAL = r"^-?\d{1,3}(\.\d{3})+(,\d+)?$|^-?\d+,\d{1,2}$"


def number_expr(col: str | pl.Expr) -> pl.Expr:
    """Vectorised parse of numeric text to Float64, handling both separator conventions and stray symbols."""
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars()
    compact = e.str.replace_all(r"[\s '’]", "").str.replace_all(r"^\((.*)\)$", "-$1")
    scientific = compact.str.contains(r"^[-+]?\d+(\.\d+)?[eE][-+]?\d+$")
    cleaned = pl.when(scientific).then(compact).otherwise(compact.str.replace_all(r"[^0-9,.\-+]", ""))
    is_comma_decimal = cleaned.str.contains(_COMMA_DECIMAL)
    normalised = (
        pl.when(scientific)
        .then(cleaned)
        .when(is_comma_decimal)
        .then(cleaned.str.replace_all(r"\.", "").str.replace(",", "."))
        .otherwise(cleaned.str.replace_all(",", ""))
    )
    return normalised.cast(pl.Float64, strict=False)


def separator_convention(values: pl.Series) -> dict[str, int]:
    """Count values written with comma-decimal vs dot-decimal conventions."""
    s = values.drop_nulls().cast(pl.String).str.replace_all(r"[^0-9,.\-]", "")
    comma = int(s.str.contains(_COMMA_DECIMAL).sum() or 0)
    dot = int(s.str.contains(r"^-?\d{1,3}(,\d{3})+(\.\d+)?$|^-?\d+\.\d+$").sum() or 0)
    return {"comma_decimal": comma, "dot_decimal": dot}


# ---- currencies, countries, phones, emails -----------------------------------------------------


def currency_from_text_expr(col: str | pl.Expr) -> pl.Expr:
    """Extract an ISO 4217 code or a known symbol from free text like 'AED 1,200' or '$350,000'."""
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars()
    code = e.str.extract(r"(?i)\b([A-Z]{3})\b", 1).str.to_uppercase()
    code = pl.when(code.is_in(list(ISO_4217))).then(code).otherwise(None)
    symbol_expr: pl.Expr = pl.lit(None, dtype=pl.String)
    # Longest symbols first so 'US$' beats '$'.
    for sym in sorted(CURRENCY_SYMBOLS, key=len, reverse=True):
        symbol_expr = (
            pl.when(e.str.contains(re.escape(sym), literal=False))
            .then(pl.lit(CURRENCY_SYMBOLS[sym]))
            .otherwise(symbol_expr)
        )
    return pl.coalesce([code, symbol_expr])


def currency_code_expr(col: str | pl.Expr) -> pl.Expr:
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars()
    up = e.str.to_uppercase()
    by_symbol: pl.Expr = pl.lit(None, dtype=pl.String)
    for sym, code in CURRENCY_SYMBOLS.items():
        by_symbol = pl.when(e == sym).then(pl.lit(code)).otherwise(by_symbol)
    return pl.coalesce([pl.when(up.is_in(list(ISO_4217))).then(up), by_symbol])


def country_code_expr(col: str | pl.Expr) -> pl.Expr:
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars().str.to_uppercase()
    alias = e.replace_strict(COUNTRY_ALIASES, default=None, return_dtype=pl.String)
    return pl.coalesce([pl.when(e.is_in(list(ISO_3166_ALPHA2))).then(e), alias])


def normalise_phone(value: str | None, default_country: str | None = None) -> str | None:
    """Return an E.164 string (+<country><number>) or None when the value cannot be a phone number."""
    if value is None:
        return None
    v = re.sub(r"(?i)(ext\.?|x)\s*\d+$", "", str(value).strip())
    v = re.sub(r"[\s().\-/]", "", v)
    if v.startswith("00"):
        v = "+" + v[2:]
    if v.startswith("+"):
        digits = v[1:]
        return v if digits.isdigit() and 8 <= len(digits) <= 15 else None
    if not v.isdigit():
        return None
    if default_country and default_country in CALLING_CODES:
        cc = CALLING_CODES[default_country]
        national = v[1:] if v.startswith("0") else v
        if national.startswith(cc) and len(national) > 10:
            national = national[len(cc) :]
        full = cc + national
        return "+" + full if 8 <= len(full) <= 15 else None
    return None


def phone_expr(col: str | pl.Expr, default_country: str | None = None) -> pl.Expr:
    e = pl.col(col) if isinstance(col, str) else col
    return e.cast(pl.String).map_elements(
        lambda v: normalise_phone(v, default_country), return_dtype=pl.String
    )


EMAIL_RE = r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"


def email_expr(col: str | pl.Expr) -> pl.Expr:
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars().str.to_lowercase()
    return pl.when(e.str.contains(EMAIL_RE)).then(e).otherwise(None)


BOOL_TRUE = ["true", "yes", "y", "1", "t"]
BOOL_FALSE = ["false", "no", "n", "0", "f"]


def bool_expr(col: str | pl.Expr) -> pl.Expr:
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars().str.to_lowercase()
    return pl.when(e.is_in(BOOL_TRUE)).then(True).when(e.is_in(BOOL_FALSE)).then(False).otherwise(None)


def cast_like(col: str, dtype: pl.DataType) -> pl.Expr:
    """Cast a column to `dtype`; text dates/datetimes are parsed (Polars 2 has no string->date cast)."""
    e = pl.col(col)
    if dtype == pl.Date:
        return e.cast(pl.String).str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False)
    if isinstance(dtype, pl.Datetime):
        return e.cast(pl.String).str.to_datetime(strict=False)
    return e.cast(dtype, strict=False)
