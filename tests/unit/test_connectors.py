"""Readers: CSV (encodings, delimiters, header rows, blank rows), Excel (title rows, sheet choice, formulas),
and the incremental database reader."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import polars as pl
import pytest

from rda.core.config import load_tunables
from rda.pipeline.connectors.csv_reader import CsvReader, detect_delimiter, detect_encoding
from rda.pipeline.connectors.db_reader import DatabaseReader
from rda.pipeline.connectors.excel_reader import ExcelReader
from rda.pipeline.template_schema import builtin_template


def read_csv(path: Path, tmp_path: Path, **kw: object) -> tuple[pl.DataFrame, object]:
    out = tmp_path / "out.parquet"
    res = CsvReader(path, work_dir=tmp_path, **kw).read(out)  # type: ignore[arg-type]
    return pl.read_parquet(out), res


def test_encoding_and_delimiter_detection() -> None:
    assert detect_encoding("é,ü\n".encode("cp1252")) in (
        "cp1252",
        "windows-1252",
        "latin-1",
        "iso8859_1",
        "cp1250",
        "iso8859_15",
    )
    assert detect_encoding(b"\xef\xbb\xbfa,b") == "utf-8-sig"
    assert detect_delimiter("a;b;c\n1;2;3\n") == ";"
    assert detect_delimiter("a\tb\n1\t2\n") == "\t"


def test_csv_with_title_rows_blank_rows_and_odd_encoding(
    synthetic: Path, manifest: dict, tmp_path: Path
) -> None:
    spec = manifest["rent_roll/messy_1.csv"]
    df, res = read_csv(synthetic / spec["name"], tmp_path)
    assert res.header_row == 3 and res.delimiter == ";"  # type: ignore[attr-defined]
    assert df.height == spec["rows"]
    assert len(df.columns) - 1 == spec["columns"]  # minus the source line column
    assert df["__line"].to_list()[:12][-1] == 13  # one blank line skipped after data row 10
    assert set(spec["headers"]) <= set(df.columns)


def test_csv_reads_everything_as_text(tmp_path: Path) -> None:
    p = tmp_path / "t.csv"
    p.write_text("id,amount,date\n007,1.50,2024-01-01\n008,abc,\n", encoding="utf-8")
    df, _ = read_csv(p, tmp_path)
    assert df["id"].to_list() == ["007", "008"]  # leading zeros kept
    assert df["amount"].to_list() == ["1.50", "abc"]  # bad values kept, not lost
    assert all(dt == pl.String for c, dt in df.schema.items() if c != "__line")


def test_csv_header_only_raises(tmp_path: Path) -> None:
    from rda.core.errors import ValidationFailure

    p = tmp_path / "h.csv"
    p.write_text("a,b\n", encoding="utf-8")
    with pytest.raises(ValidationFailure):
        read_csv(p, tmp_path)


def test_excel_title_rows_notes_sheet_and_formulas(synthetic: Path, manifest: dict, tmp_path: Path) -> None:
    spec = manifest["unit_inventory/messy_2.xlsx"]
    out = tmp_path / "x.parquet"
    res = ExcelReader(
        synthetic / spec["name"], template=builtin_template("unit_inventory"), tunables=load_tunables()
    ).read(out)
    df = pl.read_parquet(out)
    assert res.sheet == "Data" and res.header_row == 3 and res.had_formulas
    assert df.height == spec["rows"] and len(df.columns) - 1 == spec["columns"]
    assert df["Bedrooms"].drop_nulls().len() == spec["rows"]  # formula cells read as stored values


def test_excel_named_sheet_missing(synthetic: Path, tmp_path: Path) -> None:
    from rda.core.errors import ValidationFailure

    with pytest.raises(ValidationFailure, match="not in the workbook"):
        ExcelReader(synthetic / "bookings" / "messy_2.xlsx", sheet="Nope").read(tmp_path / "x.parquet")


@pytest.mark.parametrize("template", ["property_master", "unit_inventory", "rent_roll", "bookings"])
def test_all_samples_load_with_correct_counts(
    template: str, synthetic: Path, manifest: dict, tmp_path: Path
) -> None:
    for name, spec in manifest.items():
        if spec["template"] != template or spec["kind"] not in ("clean", "messy"):
            continue
        out = tmp_path / f"{Path(name).stem}.parquet"
        path = synthetic / name
        reader = (
            CsvReader(path, work_dir=tmp_path)
            if name.endswith(".csv")
            else ExcelReader(path, template=builtin_template(template), tunables=load_tunables())
        )
        res = reader.read(out)
        df = pl.read_parquet(out)
        assert (df.height, len(res.original_headers)) == (spec["rows"], spec["columns"]), name


def _source_db(path: Path) -> str:
    con = sqlite3.connect(path)
    con.execute("create table units (property_id text, unit_id text, updated_at text)")
    con.executemany(
        "insert into units values (?,?,?)",
        [("P1", f"U{i}", f"2024-01-{i:02d} 00:00:00") for i in range(1, 11)],
    )
    con.commit()
    con.close()
    return f"sqlite:///{path.as_posix()}"


def test_database_reader_incremental_by_watermark(tmp_path: Path) -> None:
    url = _source_db(tmp_path / "src.db")
    out = tmp_path / "db.parquet"
    first = DatabaseReader(
        url,
        table_name="units",
        schema=None,
        columns=None,
        watermark_column="updated_at",
        watermark_type="timestamp",
        last_watermark=None,
        batch_rows=3,
    ).read(out)
    assert first.rows == 10 and first.watermark_to == "2024-01-10 00:00:00"
    second = DatabaseReader(
        url,
        table_name="units",
        schema=None,
        columns=["unit_id"],
        watermark_column="updated_at",
        watermark_type="timestamp",
        last_watermark="2024-01-07 00:00:00",
        batch_rows=3,
    ).read(out)
    df = pl.read_parquet(out)
    assert second.rows == 3 and df["unit_id"].to_list() == ["U8", "U9", "U10"]
    assert df.columns == ["unit_id", "updated_at"]  # watermark column always included
    assert second.watermark_from == "2024-01-07 00:00:00"


def test_database_reader_missing_table(tmp_path: Path) -> None:
    from rda.core.errors import PermissionFailure

    url = _source_db(tmp_path / "src.db")
    with pytest.raises(PermissionFailure):
        DatabaseReader(
            url,
            table_name="nope",
            schema=None,
            columns=None,
            watermark_column="updated_at",
            watermark_type="timestamp",
            last_watermark=None,
        ).read(tmp_path / "x.parquet")
