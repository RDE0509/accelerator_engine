"""Recognition and mapping, PII detection and protection, fuzzy duplicates, quality score."""

from __future__ import annotations

import polars as pl
import pytest

from rda.core.config import load_tunables
from rda.pipeline.engine import pii
from rda.pipeline.engine.fuzzy import find_near_duplicates, normalise_name
from rda.pipeline.engine.recognizer import auto_map, normalise_header, recognise
from rda.pipeline.engine.scoring import ScoreComponents, uniqueness, weighted_score
from rda.pipeline.template_schema import builtin_template

T = load_tunables()


def test_normalise_header() -> None:
    assert normalise_header("Carpet Area (sq ft)") == "carpet area"
    assert normalise_header("unitNumber") == "unit number"
    assert normalise_header("  Flat_No. ") == "flat no"


def test_mapping_order_and_confidence() -> None:
    tpl = builtin_template("unit_inventory")
    cols = ["unit_id", "Flat No", "Bedroomz", "Mystery Column", "Prop Code"]
    sample = pl.DataFrame(
        {
            "unit_id": ["U1"],
            "Flat No": ["U2"],
            "Bedroomz": ["2"],
            "Mystery Column": ["zzz"],
            "Prop Code": ["P101"],
        }
    )
    res = auto_map(cols, sample, tpl, T, configured={"Flat No": "building_id"})
    by_col = {i.source_column: i for i in res.items}
    assert by_col["Flat No"].method == "configured" and by_col["Flat No"].field == "building_id"
    assert by_col["unit_id"].method == "exact" and by_col["unit_id"].confidence == 1.0
    assert by_col["Bedroomz"].method == "fuzzy" and by_col["Bedroomz"].field == "bedrooms"
    assert by_col["Prop Code"].method == "value_pattern" and by_col["Prop Code"].needs_confirmation
    assert by_col["Mystery Column"].field is None and "Mystery Column" in res.unmapped_columns


def test_never_guess_when_ambiguous() -> None:
    tpl = builtin_template("unit_inventory")
    # values fit both property_id and unit_id patterns, and neither is mapped by name: leave unmapped
    sample = pl.DataFrame({"x": ["P101", "P102"], "y": ["P103", "P104"]})
    res = auto_map(["x", "y"], sample, tpl, T)
    assert {i.field for i in res.items} == {None}


def test_recognition_prefers_the_right_template() -> None:
    templates = [builtin_template(n) for n in ("unit_inventory", "rent_roll", "bookings", "property_master")]
    cols = ["Booking ID", "Unit ID", "Buyer Name", "Booking Date", "Sale Value"]
    sample = pl.DataFrame(
        {
            "Booking ID": ["BK1"],
            "Unit ID": ["U1"],
            "Buyer Name": ["A B"],
            "Booking Date": ["2024-01-01"],
            "Sale Value": ["100"],
        }
    )
    best, scores = recognise(cols, sample, templates, T)
    assert best == "bookings" and scores[0].template == "bookings"


def test_checksums() -> None:
    assert pii.luhn_ok("4111 1111 1111 1111")
    assert not pii.luhn_ok("4111 1111 1111 1112")
    assert pii.iban_ok("GB82 WEST 1234 5698 7654 32")
    assert not pii.iban_ok("GB00 WEST 1234 5698 7654 32")


def test_mask_and_tokenise() -> None:
    assert pii.mask_value("+447700900123", 4) == "*********0123"
    assert pii.mask_value("Al", 2) == "**"  # short values fully masked
    assert pii.mask_value(None) is None
    k = b"k"
    assert pii.tokenise_value("A@Example.com ", k) == pii.tokenise_value("a@example.com", k)
    assert pii.tokenise_value("a@example.com", k) != pii.tokenise_value("a@example.com", b"other")
    assert len(pii.tokenise_value("x", k) or "") == 64


def test_protect_frame_methods() -> None:
    df = pl.DataFrame(
        {"name": ["Asha Rao"], "email": ["asha@example.com"], "address": ["1 Oak Street"], "unit": ["U1"]}
    )
    out = pii.protect_frame(df, {"name": ("mask", 2), "email": ("tokenise", 0), "address": ("drop", 0)}, b"k")
    assert out.columns == ["name", "email", "unit"]
    assert out["name"][0] == "******ao"
    assert out["email"][0] == pii.tokenise_value("asha@example.com", b"k")
    assert out["unit"][0] == "U1"


def test_pii_detection_by_name_value_and_template() -> None:
    tpl = builtin_template("bookings")
    df = pl.DataFrame(
        {
            "Customer Name": ["Asha Rao", "Kiran Patel"],
            "Contact": ["asha@example.com", "kiran@example.com"],
            "Card Number": ["4111 1111 1111 1111", "5500 0000 0000 0004"],
            "Property Name": ["Green Heights", "Sky One"],
            "Unit ID": ["U1", "U2"],
        }
    )
    found = {
        c.column: c for c in pii.detect_pii(df, {"Customer Name": "buyer_name", "Unit ID": "unit_id"}, tpl, T)
    }
    assert found["Customer Name"].pii_class == "person_name" and "template" in found["Customer Name"].evidence
    assert found["Contact"].pii_class == "email" and found["Contact"].evidence.startswith("value pattern")
    assert found["Card Number"].pii_class == "payment_card"
    assert "Property Name" not in found and "Unit ID" not in found
    assert all("Asha" not in s for s in found["Customer Name"].masked_samples)


def test_fuzzy_near_duplicates() -> None:
    assert normalise_name("Dr. Asha  RAO") == normalise_name("rao asha")
    df = pl.DataFrame({"_row_no": [1, 2, 3, 4], "name": ["Asha Rao", "Asha Raoo", "Kiran Patel", "Asha Rao"]})
    res = find_near_duplicates(
        df, "name", blocking=[], prefix_len=2, threshold=90, max_comparisons_per_block=100, max_pairs=10
    )
    pairs = {(p["row_a"], p["row_b"]) for p in res.pairs}
    assert (1, 2) in pairs and (2, 4) in pairs
    assert (1, 4) not in pairs  # identical values are exact duplicates, not near-duplicates
    assert all(set(p) == {"row_a", "row_b", "score"} for p in res.pairs)  # no values stored


def test_fuzzy_comparison_cap() -> None:
    df = pl.DataFrame({"_row_no": list(range(1, 201)), "name": [f"Person {i}" for i in range(200)]})
    res = find_near_duplicates(
        df, "name", blocking=[], prefix_len=0, threshold=99, max_comparisons_per_block=50, max_pairs=10
    )
    assert res.truncated_blocks == 1 and res.comparisons <= 66


def test_quality_score_weights() -> None:
    comps = ScoreComponents(completeness=1.0, validity=0.5, uniqueness=1.0, consistency=0.0)
    assert weighted_score(comps, T.quality_score_weights) == pytest.approx(30 + 15 + 20 + 0)
    assert uniqueness(pl.DataFrame({"k": [1, 1, 2, 3]}), ["k"]) == 0.5


def test_tunables_validation() -> None:
    with pytest.raises(ValueError, match="sum to 100"):
        load_tunables(
            overrides={
                "quality_score_weights": {
                    "completeness": 50,
                    "validity": 30,
                    "uniqueness": 20,
                    "consistency": 20,
                }
            }
        )


def test_metadata_columns_are_never_auto_mapped() -> None:
    tpl = builtin_template("property_master")
    sample = pl.DataFrame(
        {"updated_at": ["2024-06-01 00:00:00"], "_loaded": ["x"], "Acquired On": ["2020-01-01"]}
    )
    res = auto_map(["updated_at", "_loaded", "Acquired On"], sample, tpl, T)
    by_col = {i.source_column: i for i in res.items}
    assert by_col["updated_at"].field is None and by_col["_loaded"].field is None
    assert by_col["Acquired On"].field == "acquisition_date"
    res = auto_map(["updated_at"], sample, tpl, T, configured={"updated_at": "acquisition_date"})
    assert res.items[0].field == "acquisition_date"  # a person may still map it explicitly
