"""Performance acceptance: the 500,000 x 40 increment meets the configured targets (marked slow)."""

from __future__ import annotations

from pathlib import Path

import pytest

from rda.core.config import load_tunables

pytestmark = pytest.mark.slow


def test_reference_dataset_meets_targets(tmp_path: Path) -> None:
    from tools.perf.pipeline_perf import run
    from tools.synthetic.generator import large_file

    from rda.core.config import set_settings

    perf = load_tunables().performance
    path = tmp_path / "large.csv"
    large_file(path, rows=perf.reference_rows, extra_cols=perf.reference_columns - 13)
    try:
        results = run(path, tmp_path / "perf.md", use_env=False, template="unit_inventory")
    finally:
        set_settings(None)
    by_stage = {name: m for name, m, _ in results}
    core = sum(by_stage[s].seconds for s in ("secure", "ingest", "profile", "validate"))
    assert core <= perf.target_seconds_ingest_profile_validate
    assert max(m.peak_mb for m in by_stage.values()) < perf.target_peak_memory_mb
    assert results[-1][2] == perf.reference_rows  # every row published
