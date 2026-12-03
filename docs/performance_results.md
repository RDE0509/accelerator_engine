# Performance results (end to end)

Generated 2026-12-03 08:50 UTC by `python -m tools.perf.pipeline_perf`.

- Input: `unit_inventory_500k.csv`: 500,000 rows x 40 columns, 105 MB CSV
- Machine: Windows-10-10.0.19045-SP0, 12 logical CPUs, 32 GB RAM; Python 3.12.16, Polars 2.2.0
- Process: one worker process, inline orchestrator; peak = process resident memory (RSS) during the stage.

| Stage | Seconds | Peak RSS (MB) | Rows out |
|---|---:|---:|---:|
| secure | 5.5 | 122 |  |
| ingest | 0.8 | 1149 | 500000 |
| profile | 9.8 | 1179 | 500000 |
| validate | 2.4 | 1110 | 500000 |
| mask | 0.1 | 1123 | 500000 |
| publish | 15.5 | 1123 | 500000 |

| Target (config `performance`) | Measured | Met |
|---|---:|:---:|
| ingest (incl. intake scan) + profile + validate <= 300 s | 18.5 s | yes |
| peak memory < 4096 MB | 1179 MB | yes |

Notes: the intake scan here uses the built-in EICAR scanner; ClamAV adds its own scan time (network stream of the file to clamd). Publish to the SQLite development target uses batched inserts; the PostgreSQL adapter uses COPY and is faster.
