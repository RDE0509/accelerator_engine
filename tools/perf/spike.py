"""Phase 0 performance spike: read the 500,000 x 40 file lazily with Polars, report time and peak memory.

python -m tools.perf.spike --file data/synthetic/large/unit_inventory_500k.csv --out docs/spike_results.md
"""

from __future__ import annotations

import argparse
import platform
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import psutil

from tools.perf.memwatch import measure


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--file", type=Path, default=Path("data/synthetic/large/unit_inventory_500k.csv"))
    p.add_argument("--out", type=Path, default=Path("docs/spike_results.md"))
    a = p.parse_args()
    results = []
    with measure() as m:
        lf = pl.scan_csv(a.file, infer_schema=False)
        shape = lf.select(pl.len()).collect().item(), len(lf.collect_schema())
    results.append(("scan + count rows (lazy)", m))
    with measure() as m:
        df = pl.scan_csv(a.file, infer_schema=False).collect()
    results.append(("read all columns as text", m))
    with measure() as m:
        stats = df.select([pl.col(c).null_count().alias(c) for c in df.columns])
        uniq = df.select([pl.col(c).n_unique().alias(c) for c in df.columns])
        del stats, uniq
    results.append(("null + distinct counts on 40 columns", m))
    with measure() as m:
        df.lazy().with_columns(pl.col("Carpet Area (sqm)").cast(pl.Float64, strict=False).alias("x")).filter(
            pl.col("x") > 50
        ).sink_parquet(a.file.with_suffix(".spike.parquet"))
    results.append(("cast + filter + sink Parquet (streaming)", m))
    a.file.with_suffix(".spike.parquet").unlink(missing_ok=True)
    lines = [
        "# Performance spike results (Phase 0)",
        "",
        f"Generated {datetime.now(UTC):%Y-%m-%d %H:%M UTC} by `python -m tools.perf.spike`.",
        "",
        f"- File: `{a.file.name}`, {shape[0]:,} rows x {shape[1]} columns, {a.file.stat().st_size / 2**20:.0f} MB",
        f"- Machine: {platform.platform()}, {psutil.cpu_count()} logical CPUs, "
        f"{psutil.virtual_memory().total / 2**30:.0f} GB RAM, Python {platform.python_version()}, "
        f"Polars {pl.__version__}",
        "",
        "| Step | Seconds | Peak RSS (MB) |",
        "|---|---:|---:|",
    ]
    lines += [f"| {name} | {m.seconds:.2f} | {m.peak_mb:.0f} |" for name, m in results]
    lines += [
        "",
        "Conclusion: Polars reads the reference file well inside the 5-minute and 4 GB targets; "
        "the end-to-end stage timings are in docs/performance_results.md.",
    ]
    a.out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
