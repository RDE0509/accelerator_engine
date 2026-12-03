"""Dataset configuration (user input format)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from rda.pipeline.dataset_config import DatasetConfigModel

DB = {"kind": "database", "connection": "demo_source", "table": "units", "watermark_column": "updated_at"}


def test_minimal_file_config() -> None:
    cfg = DatasetConfigModel.model_validate({"source": {"kind": "file"}, "template": "unit_inventory"})
    assert cfg.load_mode == "incremental"
    assert cfg.source.kind == "file"


def test_full_database_config() -> None:
    cfg = DatasetConfigModel.model_validate(
        {
            "source": {**DB, "schema": "source_demo", "columns": ["unit_id", "property_id"]},
            "template": "unit_inventory",
            "template_version": "1.0.0",
            "column_mapping": {"unit_no": "unit_id", "notes": None},
            "source_area_unit": "sqft",
            "currency": "aed",
            "country": "ae",
            "date_order": "DMY",
            "reporting_period": {"start": "2024-01-01", "end": "2024-12-31"},
            "publish_gate": {"min_quality_score": 70, "max_quarantine_pct": 10},
            "rule_overrides": {"UI_KEY_NOT_PUBLISHED": {"action": "quarantine"}},
            "approved_values_overrides": {"unit_status": {"add": ["handed_over"]}},
            "pii_overrides": {"buyer_phone": {"method": "tokenise"}},
            "schedule": "0 3 * * *",
            "notifications": {"emails": ["ops@example.com"], "webhooks": ["https://chat.example.com/hook"]},
            "target": {"table": "unit_inventory_demo"},
        }
    )
    assert cfg.currency == "AED" and cfg.country == "AE"
    assert cfg.source.db_schema == "source_demo"  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "bad",
    [
        {"source": {**DB, "password": "x"}, "template": "unit_inventory"},
        {"source": {"kind": "file"}, "template": "unit_inventory", "api_key": "x"},
        {"source": {"kind": "file"}, "template": "unit_inventory", "schedule": "0 3 * * *"},
        {"source": {"kind": "file"}, "template": "unit_inventory", "currency": "XYZ"},
        {"source": {"kind": "file"}, "template": "unit_inventory", "country": "ZZ"},
        {"source": {"kind": "file"}, "template": "unit_inventory", "load_mode": "full"},
        {"source": {**DB, "table": "units; drop table x"}, "template": "unit_inventory"},
        {
            "source": {"kind": "file"},
            "template": "unit_inventory",
            "reporting_period": {"start": "2024-12-31", "end": "2024-01-01"},
        },
        {"source": {**DB}, "template": "unit_inventory", "schedule": "every day"},
    ],
)
def test_invalid_configs_rejected(bad: dict) -> None:  # type: ignore[type-arg]
    with pytest.raises(ValidationError):
        DatasetConfigModel.model_validate(bad)
