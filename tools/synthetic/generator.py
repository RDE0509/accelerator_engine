"""Synthetic data generator: clean, messy and hostile files for the four templates, plus a large file.

All personal data is synthetic: invented names, example.com emails, phone numbers in reserved fiction
ranges, and ID numbers in layouts that are invalid in real registries (e.g. 9xx SSN area numbers).

Per template:  clean.csv, messy_1.csv, messy_2.xlsx, messy_3.csv, hostile_1.csv (formula injection),
               hostile_2.xlsx (macro-enabled workbook)
Shared:        hostile/eicar.csv, spoofed.csv, password_protected.xlsx, legacy.xls, empty.csv,
               embedded_object.xlsx, macro.xlsm
Large:         large/unit_inventory_500k.csv (500,000 x 40), only with --large
Each file has ground truth in manifest.json (row count, column count, header -> field mapping, PII columns,
the row numbers of every injected problem) used by the golden tests.

    python -m tools.synthetic.generator --out data/synthetic [--large]
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import random
import zipfile
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

FIRST = [
    "Asha",
    "Kiran",
    "Alex",
    "Morgan",
    "Priya",
    "Omar",
    "Lena",
    "Mateo",
    "Yuki",
    "Sofia",
    "Daniel",
    "Amara",
    "Noah",
    "Fatima",
    "Lucas",
    "Mei",
    "Ravi",
    "Elena",
    "Tariq",
    "Hana",
    "Jonas",
    "Leila",
    "Arjun",
    "Clara",
    "Samir",
    "Ines",
    "Victor",
    "Nadia",
    "Theo",
    "Zara",
]
LAST = [
    "Rao",
    "Morgan",
    "Patel",
    "Haddad",
    "Novak",
    "Silva",
    "Tanaka",
    "Okafor",
    "Schmidt",
    "Rossi",
    "Kumar",
    "Larsen",
    "Mendes",
    "Farouk",
    "Ivanova",
    "Chen",
    "Duarte",
    "Kowalski",
    "Nair",
    "Becker",
    "Moreau",
    "Lindqvist",
    "Hussain",
    "Costa",
    "Varga",
    "Sato",
    "Ahmed",
    "Fischer",
    "Romero",
    "Baker",
]
STREETS = [
    "Oak Street",
    "Maple Avenue",
    "Cedar Road",
    "Harbour Lane",
    "Station Road",
    "Park Drive",
    "Mill Way",
    "Church Close",
    "Kings Court",
    "River Boulevard",
]
CITIES = [
    ("Springfield", "Central", "US"),
    ("Riverton", "North", "GB"),
    ("Lakeside", "West", "AE"),
    ("Hillview", "East", "IN"),
    ("Portmere", "South", "SG"),
]
PROPERTY_NAMES = [
    "Green Heights",
    "Palm Heights Residences",
    "Harbour View",
    "Cedar Court",
    "Maple Gardens",
    "River Park Towers",
    "Skyline One",
    "Oakwood Square",
    "Lakeshore Plaza",
    "Meridian House",
]
EICAR = r"X5O!P%@AP[4\PZX54(P^)7CC)7}$EICAR-STANDARD-ANTIVIRUS-TEST-FILE!$H+H*"
SQFT = 10.7639104167


@dataclass
class FileSpec:
    name: str
    template: str
    kind: str  # clean | messy | hostile
    rows: int
    columns: int
    headers: dict[str, str | None]  # header -> expected template field (None = should stay unmapped)
    pii_columns: list[str] = field(default_factory=list)
    issues: dict[str, list[int]] = field(default_factory=dict)  # issue -> data-row numbers (1-based)
    notes: dict[str, Any] = field(default_factory=dict)
    expected_rejection: str | None = None


class Gen:
    def __init__(self, seed: int = 42) -> None:
        self.r = random.Random(seed)

    def person(self) -> tuple[str, str]:
        return self.r.choice(FIRST), self.r.choice(LAST)

    def phone(self) -> str:
        return f"+44 7700 900{self.r.randint(0, 999):03d}"

    def email(self, first: str, last: str, n: int) -> str:
        return f"{first.lower()}.{last.lower()}{n}@example.com"

    def national_id(self) -> str:
        return f"9{self.r.randint(10, 99)}-{self.r.randint(10, 99)}-{self.r.randint(1000, 9999)}"

    def address(self) -> str:
        return f"{self.r.randint(1, 250)} {self.r.choice(STREETS)}"


# ---- writers -------------------------------------------------------------------------------------------


def write_csv(
    path: Path,
    headers: list[str],
    rows: list[list[Any]],
    *,
    delimiter: str = ",",
    encoding: str = "utf-8",
    preamble: list[list[str]] | None = None,
    blank_rows_after: set[int] | None = None,
) -> None:
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=delimiter, lineterminator="\n")
    for line in preamble or []:
        w.writerow(line)
    w.writerow(headers)
    for i, row in enumerate(rows, start=1):
        w.writerow(["" if v is None else v for v in row])
        if blank_rows_after and i in blank_rows_after:
            w.writerow([""] * len(headers))
    path.write_bytes(buf.getvalue().encode(encoding))


def write_xlsx(
    path: Path,
    headers: list[str],
    rows: list[list[Any]],
    *,
    title: str | None = None,
    notes_sheet_first: bool = False,
    formulas_col: str | None = None,
) -> None:
    from openpyxl import Workbook

    wb = Workbook()
    ws = wb.active
    if notes_sheet_first:
        ws.title = "Notes"
        ws["A1"] = "Export notes"
        ws["A2"] = "Generated by the synthetic generator. Data is on the next sheet."
        ws = wb.create_sheet("Data")
    else:
        ws.title = "Data"
    if title:
        ws.append([title])
        ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=min(6, len(headers)))
        ws.append([])
    ws.append(headers)
    for row in rows:
        ws.append(row)
    if formulas_col:
        # a legitimate formula column (stored values are read; formulas are recorded)
        col_idx = headers.index(formulas_col) + 1
        from openpyxl.utils import get_column_letter

        letter = get_column_letter(col_idx)
        start = (3 if title else 1) + 1
        for i in range(len(rows)):
            r = start + i
            cell = ws[f"{letter}{r}"]
            value = cell.value
            if isinstance(value, (int, float)):
                cell.value = f"={value}*1"
    wb.save(path)


def add_vba(path: Path, out: Path) -> None:
    """Turn a workbook into a macro-enabled one by adding a vbaProject part and its content type."""
    with zipfile.ZipFile(path) as zin, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if item.filename == "[Content_Types].xml":
                data = data.replace(
                    b"</Types>",
                    b'<Default Extension="bin" ContentType="application/vnd.ms-office.vbaProject"/></Types>',
                )
                data = data.replace(b"spreadsheetml.sheet.main+xml", b"sheet.macroEnabled.main+xml")
            zout.writestr(item, data)
        zout.writestr(
            "xl/vbaProject.bin", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 504 + b"Attribute VB_Name"
        )


def add_embedding(path: Path, out: Path) -> None:
    with zipfile.ZipFile(path) as zin, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            zout.writestr(item, zin.read(item.filename))
        zout.writestr("xl/embeddings/oleObject1.bin", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 504)


def fake_ole(encrypted: bool) -> bytes:
    """Minimal compound-file bytes: an encrypted OOXML package or a legacy .xls workbook."""
    names = ["EncryptionInfo", "EncryptedPackage"] if encrypted else ["Workbook", "SummaryInformation"]
    body = b"".join(n.encode("utf-16-le") + b"\x00\x00" * (32 - len(n)) for n in names)
    return b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 504 + body + b"\x00" * 1024


# ---- template data -----------------------------------------------------------------------------------


def unit_rows(g: Gen, n: int, props: int = 6) -> list[dict[str, Any]]:
    rows = []
    types = [
        ("studio", 0, 1),
        ("1br", 1, 1),
        ("2br", 2, 2),
        ("3br", 3, 2),
        ("office", 0, 1),
        ("retail", 0, 1),
    ]
    for i in range(n):
        p = i % props
        utype, beds, baths = g.r.choice(types)
        base = {0: 35, 1: 55, 2: 90, 3: 130}.get(beds, 80) if utype not in ("office", "retail") else 110
        net = round(base * g.r.uniform(0.85, 1.15), 1)
        gross = round(net * g.r.uniform(1.12, 1.25), 1)
        rows.append(
            {
                "property_id": f"P{101 + p}",
                "unit_id": f"U{(i // props) + 1:03d}",
                "building_id": f"T{p % 2 + 1}",
                "unit_type": utype,
                "floor_number": g.r.randint(0, 30),
                "bedrooms": beds,
                "bathrooms": baths,
                "net_area": net,
                "gross_area": gross,
                "area_unit": "sqm",
                "occupancy_status": g.r.choice(["available", "occupied", "reserved", "sold"]),
                "list_price": int(gross * g.r.uniform(2500, 4500)) // 100 * 100,
                "currency": "AED",
            }
        )
    return rows


def property_rows(g: Gen, n: int) -> list[dict[str, Any]]:
    rows = []
    for i in range(n):
        city, region, country = g.r.choice(CITIES)
        gross = round(g.r.uniform(4000, 60000), 0)
        rows.append(
            {
                "property_id": f"P{101 + i}",
                "property_code": f"PC{101 + i}",
                "property_name": f"{PROPERTY_NAMES[i % len(PROPERTY_NAMES)]} {i // len(PROPERTY_NAMES) + 1}",
                "asset_level": "property",
                "property_type": g.r.choice(["residential", "commercial", "mixed_use"]),
                "property_status": g.r.choice(["active", "under_construction", "planned"]),
                "acquisition_date": date(2010, 1, 1) + timedelta(days=g.r.randint(0, 5000)),
                "address_line_1": g.address(),
                "city": city,
                "state_province": region,
                "postal_code": f"{g.r.randint(10000, 99999)}",
                "country_code": country,
                "latitude": round(g.r.uniform(-60, 60), 6),
                "longitude": round(g.r.uniform(-150, 150), 6),
                "gross_area": gross,
                "net_area": round(gross * g.r.uniform(0.75, 0.9), 0),
                "number_of_floors": g.r.randint(2, 45),
                "construction_year": g.r.randint(1960, 2024),
            }
        )
    return rows


def rent_rows(g: Gen, n: int, reporting: date) -> list[dict[str, Any]]:
    rows = []
    for i in range(n):
        first, last = g.person()
        start = date(2023, 1, 1) + timedelta(days=g.r.randint(0, 600))
        occupied = g.r.random() < 0.8
        rows.append(
            {
                "property_id": f"P{201 + i % 4}",
                "unit_id": f"A-{100 + i}",
                "lease_id": f"LE{500 + i}",
                "tenant_id": f"T{900 + i}",
                "tenant_name": f"{first} {last}" if occupied else None,
                "tenant_email": g.email(first, last, i) if occupied else None,
                "tenant_phone": g.phone() if occupied else None,
                "unit_status": "occupied" if occupied else "vacant",
                "lease_start": start,
                "lease_end": start + timedelta(days=365 * g.r.choice([1, 2, 3]) - 1),
                "contracted_rent": g.r.randint(15, 45) * 1000 if occupied else None,
                "rent_frequency": "monthly",
                "currency": "INR",
                "deposit_amount": g.r.randint(30, 90) * 1000 if occupied else None,
                "net_area": round(g.r.uniform(40, 140), 1),
                "reporting_date": reporting,
            }
        )
    return rows


def booking_rows(g: Gen, n: int) -> list[dict[str, Any]]:
    rows = []
    for i in range(n):
        first, last = g.person()
        rows.append(
            {
                "booking_id": f"BK{1000 + i}",
                "property_id": f"P{301 + i % 3}",
                "unit_id": f"U{100 + i}",
                "buyer_name": f"{first} {last}",
                "buyer_email": g.email(first, last, i),
                "buyer_phone": g.phone(),
                "buyer_id_number": g.national_id(),
                "buyer_address": f"{g.address()}, {g.r.choice(CITIES)[0]}",
                "booking_date": date(2024, 1, 1) + timedelta(days=g.r.randint(0, 300)),
                "booking_price": g.r.randint(300, 1500) * 1000,
                "currency": "USD",
                "payment_plan": g.r.choice(["full_payment", "construction_linked", "time_linked"]),
                "booking_status": g.r.choice(["booked", "reserved", "agreement_signed"]),
                "agent_name": f"Agent {g.r.randint(1, 20)}",
            }
        )
    return rows


CLEAN_HEADERS: dict[str, dict[str, str]] = {
    "unit_inventory": {
        "Property ID": "property_id",
        "Unit ID": "unit_id",
        "Building": "building_id",
        "Unit Type": "unit_type",
        "Floor": "floor_number",
        "Bedrooms": "bedrooms",
        "Bathrooms": "bathrooms",
        "Carpet Area (sqm)": "net_area",
        "Built-up Area (sqm)": "gross_area",
        "Area Unit": "area_unit",
        "Status": "occupancy_status",
        "List Price": "list_price",
        "Currency": "currency",
    },
    "property_master": {
        "Property ID": "property_id",
        "Property Code": "property_code",
        "Property Name": "property_name",
        "Asset Level": "asset_level",
        "Property Type": "property_type",
        "Status": "property_status",
        "Acquisition Date": "acquisition_date",
        "Address Line 1": "address_line_1",
        "City": "city",
        "State": "state_province",
        "Postal Code": "postal_code",
        "Country": "country_code",
        "Latitude": "latitude",
        "Longitude": "longitude",
        "Gross Area (sqm)": "gross_area",
        "Net Area (sqm)": "net_area",
        "Floors": "number_of_floors",
        "Year Built": "construction_year",
    },
    "rent_roll": {
        "Property ID": "property_id",
        "Unit ID": "unit_id",
        "Lease ID": "lease_id",
        "Tenant ID": "tenant_id",
        "Tenant Name": "tenant_name",
        "Tenant Email": "tenant_email",
        "Tenant Phone": "tenant_phone",
        "Status": "unit_status",
        "Lease Start": "lease_start",
        "Lease End": "lease_end",
        "Monthly Rent": "contracted_rent",
        "Rent Frequency": "rent_frequency",
        "Currency": "currency",
        "Deposit": "deposit_amount",
        "Area (sqm)": "net_area",
        "Reporting Date": "reporting_date",
    },
    "bookings": {
        "Booking ID": "booking_id",
        "Property ID": "property_id",
        "Unit ID": "unit_id",
        "Buyer Name": "buyer_name",
        "Buyer Email": "buyer_email",
        "Buyer Phone": "buyer_phone",
        "Buyer ID Number": "buyer_id_number",
        "Buyer Address": "buyer_address",
        "Booking Date": "booking_date",
        "Booking Price": "booking_price",
        "Currency": "currency",
        "Payment Plan": "payment_plan",
        "Booking Status": "booking_status",
        "Agent": "agent_name",
    },
}

MESSY_HEADERS: dict[str, dict[str, str]] = {
    "unit_inventory": {
        "Prop Code": "property_id",
        "Flat No": "unit_id",
        "Tower": "building_id",
        "Config": "unit_type",
        "Level": "floor_number",
        "Beds": "bedrooms",
        "Baths": "bathrooms",
        "Net Area": "net_area",
        "Gross Area": "gross_area",
        "UOM": "area_unit",
        "Availability": "occupancy_status",
        "Asking Price": "list_price",
        "CCY": "currency",
    },
    "property_master": {
        "Asset ID": "property_id",
        "Code": "property_code",
        "Name": "property_name",
        "Level": "asset_level",
        "Type": "property_type",
        "Lifecycle Status": "property_status",
        "Acquired On": "acquisition_date",
        "Street": "address_line_1",
        "Town": "city",
        "Region": "state_province",
        "Zip": "postal_code",
        "Nation": "country_code",
        "Lat": "latitude",
        "Lng": "longitude",
        "GFA (sq ft)": "gross_area",
        "NLA (sq ft)": "net_area",
        "No of Floors": "number_of_floors",
        "Year of Construction": "construction_year",
    },
    "rent_roll": {
        "Prop": "property_id",
        "Flat No": "unit_id",
        "Contract No": "lease_id",
        "Tenant Code": "tenant_id",
        "Lessee": "tenant_name",
        "Email": "tenant_email",
        "Mobile": "tenant_phone",
        "Occupancy": "unit_status",
        "Start Date": "lease_start",
        "Expiry Date": "lease_end",
        "Current Rent": "contracted_rent",
        "Frequency": "rent_frequency",
        "Cur": "currency",
        "Security Deposit": "deposit_amount",
        "Leased Area": "net_area",
        "As of Date": "reporting_date",
    },
    "bookings": {
        "Booking Ref": "booking_id",
        "Property Ref": "property_id",
        "Unit No": "unit_id",
        "Customer Name": "buyer_name",
        "Email ID": "buyer_email",
        "Mobile Number": "buyer_phone",
        "Passport No": "buyer_id_number",
        "Correspondence Address": "buyer_address",
        "Date of Booking": "booking_date",
        "Sale Value": "booking_price",
        "CCY": "currency",
        "Plan": "payment_plan",
        "Status": "booking_status",
        "Sales Person": "agent_name",
    },
}

PII_FIELDS = {
    "rent_roll": ["tenant_name", "tenant_email", "tenant_phone"],
    "bookings": ["buyer_name", "buyer_email", "buyer_phone", "buyer_id_number", "buyer_address"],
    "unit_inventory": [],
    "property_master": [],
}


def fmt_date(d: date, style: str) -> str:
    return {
        "iso": d.isoformat(),
        "dmy": d.strftime("%d/%m/%Y"),
        "mdy": d.strftime("%m/%d/%Y"),
        "named": d.strftime("%d-%b-%Y"),
    }[style]


def records(rows: list[dict[str, Any]], headers: dict[str, str]) -> list[list[Any]]:
    return [[r.get(f) for f in headers.values()] for r in rows]


# ---- per-template file sets -----------------------------------------------------------------------------


def build_template(g: Gen, template: str, out: Path, n: int = 120) -> list[FileSpec]:
    out.mkdir(parents=True, exist_ok=True)
    specs: list[FileSpec] = []
    reporting = date(2024, 11, 30)
    make = {
        "unit_inventory": lambda: unit_rows(g, n),
        "property_master": lambda: property_rows(g, n),
        "rent_roll": lambda: rent_rows(g, n, reporting),
        "bookings": lambda: booking_rows(g, n),
    }[template]
    clean_h = CLEAN_HEADERS[template]
    messy_h = MESSY_HEADERS[template]
    pii_clean = [h for h, f in clean_h.items() if f in PII_FIELDS[template]]
    pii_messy = [h for h, f in messy_h.items() if f in PII_FIELDS[template]]

    # clean: ISO dates, canonical units, one currency, no problems
    rows = make()
    clean = [{k: (v.isoformat() if isinstance(v, date) else v) for k, v in r.items()} for r in rows]
    write_csv(out / "clean.csv", list(clean_h), records(clean, clean_h))
    specs.append(
        FileSpec(
            f"{template}/clean.csv", template, "clean", len(clean), len(clean_h), dict(clean_h), pii_clean
        )
    )

    for variant in (1, 2, 3):
        rows = make()
        issues: dict[str, list[int]] = {}
        headers = messy_h if variant != 2 else clean_h
        styles = ["iso", "dmy", "named"] if variant != 3 else ["mdy", "iso"]
        messy = mutate(g, template, rows, variant, issues, styles)
        name = f"messy_{variant}.{'xlsx' if variant == 2 else 'csv'}"
        if variant == 1:
            blank = {10, 40}
            write_csv(
                out / name,
                list(headers),
                records(messy, headers),
                delimiter=";",
                encoding="cp1252",
                preamble=[[f"{template} export"], ["generated for testing"]],
                blank_rows_after=blank,
            )
            # data-row numbers shift by one for every blank line inserted before them
            issues = {k: [shift(rn, blank) for rn in v] for k, v in issues.items()}
            notes: dict[str, Any] = {"encoding": "cp1252", "delimiter": ";", "header_row": 3, "blank_rows": 2}
        elif variant == 2:
            write_xlsx(
                out / name,
                list(headers),
                records(messy, headers),
                title=f"{template.title()} report",
                notes_sheet_first=True,
                formulas_col=next(
                    (h for h, f in headers.items() if f in ("bedrooms", "floor_number", "number_of_floors")),
                    None,
                ),
            )
            notes = {"sheet": "Data", "header_row": 3, "formulas": True}
        else:
            write_csv(out / name, list(headers), records(messy, headers), encoding="utf-8-sig")
            notes = {"encoding": "utf-8-sig", "date_order": "MDY"}
        specs.append(
            FileSpec(
                f"{template}/{name}",
                template,
                "messy",
                len(messy),
                len(headers),
                dict(headers),
                pii_messy if variant != 2 else pii_clean,
                issues,
                notes,
            )
        )

    # hostile 1: formula injection in a CSV
    rows = [{k: (v.isoformat() if isinstance(v, date) else v) for k, v in r.items()} for r in make()[:20]]
    first_text = next(f for f in clean_h.values() if f not in ("property_id",))
    rows[3][first_text] = "=cmd|' /C calc'!A0"
    rows[7][first_text] = "@SUM(1+1)*cmd|' /C calc'!A0"
    write_csv(out / "hostile_1.csv", list(clean_h), records(rows, clean_h))
    specs.append(
        FileSpec(
            f"{template}/hostile_1.csv",
            template,
            "hostile",
            20,
            len(clean_h),
            dict(clean_h),
            expected_rejection="formula_injection",
        )
    )
    # hostile 2: macro-enabled workbook saved as .xlsx
    tmp = out / "_tmp.xlsx"
    write_xlsx(tmp, list(clean_h), records(rows, clean_h))
    add_vba(tmp, out / "hostile_2.xlsx")
    tmp.unlink()
    specs.append(
        FileSpec(
            f"{template}/hostile_2.xlsx",
            template,
            "hostile",
            20,
            len(clean_h),
            dict(clean_h),
            expected_rejection="macro_enabled",
        )
    )
    return specs


def shift(row_no: int, blank_after: set[int]) -> int:
    return row_no + sum(1 for b in blank_after if b < row_no)


def mutate(
    g: Gen,
    template: str,
    rows: list[dict[str, Any]],
    variant: int,
    issues: dict[str, list[int]],
    styles: list[str],
) -> list[dict[str, Any]]:
    """Inject realistic problems and record the data-row numbers (1-based) of each."""
    out = []
    for i, r in enumerate(rows, start=1):
        r = dict(r)
        style = styles[i % len(styles)]
        for k, v in list(r.items()):
            if isinstance(v, date):
                r[k] = fmt_date(v, style)
        out.append(r)

    def mark(issue: str, row_no: int) -> None:
        issues.setdefault(issue, []).append(row_no)

    n = len(out)
    if template == "unit_inventory":
        for i in range(n):  # mixed units: a third of rows in sq ft
            if i % 3 == 0:
                r = out[i]
                if variant == 1:  # unit written in the value
                    r["net_area"] = f"{round(r['net_area'] * SQFT):,} sq ft"
                    r["gross_area"] = f"{round(r['gross_area'] * SQFT):,} sq ft"
                    r["area_unit"] = None
                else:  # unit in the UOM column
                    r["net_area"] = round(r["net_area"] * SQFT)
                    r["gross_area"] = round(r["gross_area"] * SQFT)
                    r["area_unit"] = "Sq.Ft"
                mark("mixed_units", i + 1)
        if variant == 1:
            for i in (5, 6):  # duplicate units -> block rule
                out[i + 20]["property_id"], out[i + 20]["unit_id"] = out[i]["property_id"], out[i]["unit_id"]
                mark("duplicate_unit", i + 1)
                mark("duplicate_unit", i + 21)
        for i in (12, 30):  # net larger than gross -> flag
            r = out[i]
            if isinstance(r["net_area"], str):
                continue
            r["net_area"], r["gross_area"] = r["gross_area"], r["net_area"]
            mark("net_gt_gross", i + 1)
        out[15]["occupancy_status"] = "Avail"
        out[16]["occupancy_status"] = "Bogus status"
        mark("status_not_approved", 17)
        out[18]["currency"] = "XYZ"
        mark("bad_currency", 19)
        out[25]["list_price"] = "N/A"
    elif template == "property_master":
        if variant != 2:
            for r in out:  # headers say sq ft
                r["gross_area"] = round(r["gross_area"] * SQFT)
                r["net_area"] = round(r["net_area"] * SQFT)
            issues["all_sqft"] = [1]
        out[4]["property_name"] = out[3]["property_name"] + "."  # near-duplicate name, same city
        out[4]["city"] = out[3]["city"]
        mark("near_duplicate_name", 4)
        mark("near_duplicate_name", 5)
        out[8]["country_code"] = "Narnia"
        mark("bad_country", 9)
        out[9]["latitude"] = 123.4
        mark("bad_latitude", 10)
        out[11]["property_type"] = "Apartment Building"
        out[12]["construction_year"] = 1500
        mark("bad_year", 13)
    elif template == "rent_roll":
        for i in (4, 9, 14):  # lease end before start -> quarantine
            r = out[i]
            r["lease_end"], r["lease_start"] = r["lease_start"], r["lease_end"]
            mark("end_before_start", i + 1)
        occ = [i for i, r in enumerate(out) if r["unit_status"] == "occupied" and i not in (4, 9, 14)]
        for i in occ[5:7]:  # occupied with zero rent -> quarantine
            out[i]["contracted_rent"] = 0
            mark("zero_rent", i + 1)
        named = [i for i in occ[10:] if out[i]["tenant_name"]]
        a, b = named[0], named[1]
        out[b]["tenant_name"] = out[a]["tenant_name"].replace(" ", "  ") + "e"  # near-duplicate tenant
        mark("near_duplicate_name", a + 1)
        mark("near_duplicate_name", b + 1)
        for i in (20, 21):  # mixed currencies
            out[i]["currency"] = "AED"
            mark("mixed_currency", i + 1)
        if variant == 3:
            for r in out:
                r["contracted_rent"] = (
                    f"₹{r['contracted_rent']:,}"
                    if isinstance(r["contracted_rent"], int)
                    else r["contracted_rent"]
                )
    elif template == "bookings":
        out[10]["booking_date"] = "31/02/2024"  # invalid date -> quarantine
        mark("invalid_date", 11)
        out[12]["booking_date"] = fmt_date(date(2019, 5, 1), "iso")  # outside reporting period
        mark("out_of_period", 13)
        out[20]["property_id"], out[20]["unit_id"] = out[19]["property_id"], out[19]["unit_id"]
        out[19]["booking_status"] = out[20]["booking_status"] = "booked"
        mark("unit_sold_twice", 20)
        mark("unit_sold_twice", 21)
        first, last = out[30]["buyer_name"].split(" ", 1)
        out[31]["buyer_name"] = f"{first} {last[:-1] + last[-1] * 2}"
        mark("near_duplicate_name", 31)
        mark("near_duplicate_name", 32)
        out[40]["booking_price"] = 0
        mark("zero_price", 41)
        for i in (50, 51):
            out[i]["currency"] = "EUR"
            mark("mixed_currency", i + 1)
        if variant == 3:
            for r in out:
                if isinstance(r["booking_price"], int) and r["booking_price"]:
                    r["booking_price"] = f"${r['booking_price']:,}"
                    r["currency"] = r["currency"] if r["currency"] != "USD" else None
    return out


def shared_hostile(out: Path, g: Gen) -> list[FileSpec]:
    out.mkdir(parents=True, exist_ok=True)
    specs = []
    (out / "eicar.csv").write_text(EICAR + "\n", encoding="ascii")
    specs.append(FileSpec("hostile/eicar.csv", "*", "hostile", 0, 0, {}, expected_rejection="malware_found"))
    # spoofed: a PNG named .csv, and a workbook named .csv
    (out / "spoofed.csv").write_bytes(b"\x89PNG\r\n\x1a\n" + bytes(range(256)) * 4)
    specs.append(FileSpec("hostile/spoofed.csv", "*", "hostile", 0, 0, {}, expected_rejection="spoofed_type"))
    write_xlsx(out / "_wb.xlsx", ["a", "b"], [[1, 2]])
    (out / "workbook_named.csv").write_bytes((out / "_wb.xlsx").read_bytes())
    specs.append(
        FileSpec("hostile/workbook_named.csv", "*", "hostile", 0, 0, {}, expected_rejection="spoofed_type")
    )
    (out / "text_named.xlsx").write_text("a,b\n1,2\n", encoding="utf-8")
    specs.append(
        FileSpec("hostile/text_named.xlsx", "*", "hostile", 0, 0, {}, expected_rejection="spoofed_type")
    )
    (out / "password_protected.xlsx").write_bytes(fake_ole(encrypted=True))
    specs.append(
        FileSpec(
            "hostile/password_protected.xlsx",
            "*",
            "hostile",
            0,
            0,
            {},
            expected_rejection="password_protected",
        )
    )
    (out / "legacy.xls").write_bytes(fake_ole(encrypted=False))
    specs.append(FileSpec("hostile/legacy.xls", "*", "hostile", 0, 0, {}, expected_rejection="legacy_xls"))
    (out / "empty.csv").write_bytes(b"")
    specs.append(FileSpec("hostile/empty.csv", "*", "hostile", 0, 0, {}, expected_rejection="empty_file"))
    (out / "notes.pdf").write_bytes(b"%PDF-1.7\n%synthetic\n")
    specs.append(
        FileSpec("hostile/notes.pdf", "*", "hostile", 0, 0, {}, expected_rejection="unsupported_type")
    )
    add_embedding(out / "_wb.xlsx", out / "embedded_object.xlsx")
    specs.append(
        FileSpec(
            "hostile/embedded_object.xlsx", "*", "hostile", 0, 0, {}, expected_rejection="embedded_object"
        )
    )
    add_vba(out / "_wb.xlsx", out / "macro.xlsm")
    specs.append(FileSpec("hostile/macro.xlsm", "*", "hostile", 0, 0, {}, expected_rejection="macro_enabled"))
    (out / "_wb.xlsx").unlink()
    return specs


def large_file(path: Path, rows: int = 500_000, extra_cols: int = 27) -> FileSpec:
    """500,000 x 40 unit inventory file, built with vectorised Polars expressions (fast, low memory)."""
    import polars as pl

    path.parent.mkdir(parents=True, exist_ok=True)
    lf = (
        pl.LazyFrame()
        .select(pl.int_range(0, rows, dtype=pl.Int64).alias("i"))
        .with_columns(((pl.col("i") * 2654435761) % 4294967296).alias("h"))
    )
    cols = [
        ("Property ID", pl.format("P{}", (pl.col("i") // 500) + 100)),
        ("Unit ID", pl.format("U{}", (pl.col("i") % 500) + 1)),
        ("Building", pl.format("T{}", pl.col("h") % 3 + 1)),
        (
            "Unit Type",
            pl.when(pl.col("h") % 4 == 0)
            .then(pl.lit("studio"))
            .when(pl.col("h") % 4 == 1)
            .then(pl.lit("1br"))
            .when(pl.col("h") % 4 == 2)
            .then(pl.lit("2br"))
            .otherwise(pl.lit("3br")),
        ),
        ("Floor", (pl.col("h") % 40).cast(pl.String)),
        ("Bedrooms", (pl.col("h") % 4).cast(pl.String)),
        ("Bathrooms", (pl.col("h") % 3 + 1).cast(pl.String)),
        ("Carpet Area (sqm)", (40 + pl.col("h") % 120).cast(pl.String)),
        ("Built-up Area (sqm)", (50 + pl.col("h") % 120 + 15).cast(pl.String)),
        ("Area Unit", pl.lit("sqm")),
        ("Status", pl.when(pl.col("h") % 3 == 0).then(pl.lit("available")).otherwise(pl.lit("occupied"))),
        ("List Price", (200000 + (pl.col("h") % 900) * 1000).cast(pl.String)),
        ("Currency", pl.lit("AED")),
    ]
    for k in range(extra_cols):
        cols.append((f"Attribute {k + 1:02d}", pl.format("v{}-{}", pl.col("h") % (k + 7), k)))
    lf = lf.select([e.alias(name) for name, e in cols])
    lf.sink_csv(path)
    return FileSpec(
        f"large/{path.name}",
        "unit_inventory",
        "large",
        rows,
        len(cols),
        {n: CLEAN_HEADERS["unit_inventory"].get(n) for n, _ in cols},
    )


def generate(out: Path, *, large: bool = False, seed: int = 42, rows: int = 120) -> dict[str, Any]:
    g = Gen(seed)
    specs: list[FileSpec] = []
    for template in ("property_master", "unit_inventory", "rent_roll", "bookings"):
        specs += build_template(g, template, out / template, n=rows)
    specs += shared_hostile(out / "hostile", g)
    if large:
        specs.append(large_file(out / "large" / "unit_inventory_500k.csv"))
    manifest = {"seed": seed, "files": [s.__dict__ for s in specs]}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    return manifest


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, default=Path("data/synthetic"))
    p.add_argument("--large", action="store_true", help="also write the 500,000 x 40 file")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--rows", type=int, default=120)
    a = p.parse_args()
    m = generate(a.out, large=a.large, seed=a.seed, rows=a.rows)
    print(f"wrote {len(m['files'])} files to {a.out}")


if __name__ == "__main__":
    main()
