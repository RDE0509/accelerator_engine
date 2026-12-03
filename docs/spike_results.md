# Performance spike results (Phase 0)

Generated 2026-12-03 08:49 UTC by `python -m tools.perf.spike`.

- File: `unit_inventory_500k.csv`, 500,000 rows x 40 columns, 105 MB
- Machine: Windows-10-10.0.19045-SP0, 12 logical CPUs, 32 GB RAM, Python 3.12.16, Polars 2.2.0

| Step | Seconds | Peak RSS (MB) |
|---|---:|---:|
| scan + count rows (lazy) | 0.02 | 50 |
| read all columns as text | 0.11 | 432 |
| null + distinct counts on 40 columns | 0.06 | 433 |
| cast + filter + sink Parquet (streaming) | 0.17 | 782 |

Conclusion: Polars reads the reference file well inside the 5-minute and 4 GB targets; the end-to-end stage timings are in docs/performance_results.md.
