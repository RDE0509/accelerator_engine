"""Every rule check type (pass, fail, edge) and every action."""

from __future__ import annotations

from datetime import date
from typing import Any

import polars as pl
import pytest

from rda.pipeline.engine.actions import (
    FLAGS_COL,
    WARNINGS_COL,
    apply_actions,
    format_message,
    quarantine_reasons,
)
from rda.pipeline.engine.rule_compiler import attach_target_lookups, compile_rules, evaluate
from rda.pipeline.template_schema import parse_template

FIELDS = [
    {"name": "k", "type": "string", "required": True},
    {"name": "k2", "type": "string"},
    {"name": "n", "type": "decimal"},
    {"name": "m", "type": "decimal"},
    {"name": "s", "type": "string", "allowed_values": "unit_status"},
    {"name": "d1", "type": "date"},
    {"name": "d2", "type": "date"},
    {"name": "net", "type": "area", "unit_field": "unit"},
    {"name": "unit", "type": "string"},
]


def tpl(rule: dict[str, Any]) -> Any:
    base = {
        "name": "t",
        "version": "1",
        "title": "t",
        "business_key": ["k"],
        "fields": FIELDS,
        "rules": [{"name": rule["id"], "message": f"{rule['id']} failed for {{k}}", **rule}],
    }
    return parse_template(base, merge_shared=False)


def run_rule(rule: dict[str, Any], df: pl.DataFrame, **kwargs: Any) -> list[bool]:
    t = tpl(rule)
    df = df.with_columns(pl.int_range(1, df.height + 1).alias("_row_no"))
    rules = compile_rules(t, df.columns, dataset_name="ds", **kwargs)
    lookup = kwargs.pop("lookup", None) if "lookup" in kwargs else None
    del lookup
    out = evaluate(df, rules)
    return out[f"__r__{rule['id']}"].to_list()


def test_required() -> None:
    df = pl.DataFrame({"k": ["a", None, "c"], "k2": ["x", "y", None]})
    assert run_rule({"id": "R", "check": "required", "columns": ["k", "k2"], "action": "quarantine"}, df) == [
        True,
        False,
        False,
    ]


def test_required_on_unmapped_field_fails_all() -> None:
    df = pl.DataFrame({"k": ["a", "b"]})
    assert run_rule({"id": "R", "check": "required", "columns": ["k2"], "action": "quarantine"}, df) == [
        False,
        False,
    ]


def test_unique_with_nulls_and_when() -> None:
    df = pl.DataFrame({"k": ["a", "a", "b", None, None], "s": ["sold", "vacant", "sold", "sold", "sold"]})
    assert run_rule({"id": "U", "check": "unique", "columns": ["k"], "action": "block"}, df) == [
        False,
        False,
        True,
        True,
        True,
    ]  # nulls are left to the required rule
    assert run_rule(
        {"id": "U", "check": "unique", "columns": ["k"], "action": "block", "when": "s = 'sold'"}, df
    ) == [True, True, True, True, True]


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        ({"min": 0}, [False, True, True, True]),
        ({"min": 0, "min_inclusive": False}, [False, False, True, True]),
        ({"min": 0, "max": 5}, [False, True, True, False]),
        ({"min": 0, "required": True}, [False, True, True, True]),
    ],
)
def test_range(params: dict[str, Any], expected: list[bool]) -> None:
    df = pl.DataFrame({"n": [-1.0, 0.0, 5.0, 10.0]})
    assert (
        run_rule({"id": "G", "check": "range", "columns": ["n"], "params": params, "action": "flag"}, df)
        == expected
    )


def test_range_null_handling() -> None:
    df = pl.DataFrame({"n": [None, 1.0]}, schema={"n": pl.Float64})
    assert run_rule(
        {"id": "G", "check": "range", "columns": ["n"], "params": {"min": 0}, "action": "flag"}, df
    ) == [True, True]
    assert run_rule(
        {
            "id": "G",
            "check": "range",
            "columns": ["n"],
            "params": {"min": 0, "required": True},
            "action": "flag",
        },
        df,
    ) == [False, True]


def test_expr_and_when() -> None:
    df = pl.DataFrame({"n": [1.0, 5.0, None], "m": [2.0, 2.0, 1.0]})
    assert run_rule({"id": "E", "check": "expr", "expr": "n < m", "action": "warn"}, df) == [
        True,
        False,
        True,
    ]


def test_in_set_values_vocab_and_invalid_input() -> None:
    df = pl.DataFrame({"s": ["occupied", "bogus", None], "__inv__s": [False, False, False]})
    assert run_rule(
        {
            "id": "S",
            "check": "in_set",
            "columns": ["s"],
            "params": {"vocab": "unit_status"},
            "action": "warn",
        },
        df,
    ) == [True, False, True]
    df2 = pl.DataFrame({"k2": ["X", "Y"]})
    assert run_rule(
        {"id": "S", "check": "in_set", "columns": ["k2"], "params": {"values": ["X"]}, "action": "warn"}, df2
    ) == [True, False]
    df3 = pl.DataFrame({"k2": [None, "X"], "__inv__k2": [True, False]})  # 'Narnia' parsed to null
    assert run_rule(
        {
            "id": "S",
            "check": "in_set",
            "columns": ["k2"],
            "params": {"values": ["X"]},
            "action": "quarantine",
        },
        df3,
    ) == [False, True]


def test_in_set_client_override() -> None:
    df = pl.DataFrame({"s": ["handed_over"]})
    rule = {
        "id": "S",
        "check": "in_set",
        "columns": ["s"],
        "params": {"vocab": "unit_status"},
        "action": "warn",
    }
    assert run_rule(rule, df) == [False]
    assert run_rule(rule, df, approved_overrides={"unit_status": {"add": ["handed_over"]}}) == [True]


@pytest.mark.parametrize(
    ("op", "expected"),
    [
        ("<=", [True, False, True, True]),
        ("<", [False, False, True, True]),
        ("==", [True, False, False, True]),
    ],
)
def test_cross_field(op: str, expected: list[bool]) -> None:
    df = pl.DataFrame({"n": [2.0, 3.0, 1.0, None], "m": [2.0, 2.0, 2.0, 2.0]})
    assert (
        run_rule(
            {
                "id": "C",
                "check": "cross_field",
                "columns": ["n", "m"],
                "params": {"op": op},
                "action": "flag",
            },
            df,
        )
        == expected
    )


def test_date_order() -> None:
    df = pl.DataFrame(
        {
            "d1": [date(2024, 1, 1), date(2024, 5, 1), date(2024, 1, 1), None],
            "d2": [date(2024, 12, 31), date(2024, 1, 1), date(2024, 1, 1), date(2024, 1, 1)],
        }
    )
    assert run_rule(
        {"id": "D", "check": "date_order", "columns": ["d1", "d2"], "action": "quarantine"}, df
    ) == [True, False, False, True]
    assert run_rule(
        {
            "id": "D",
            "check": "date_order",
            "columns": ["d1", "d2"],
            "params": {"allow_equal": True},
            "action": "quarantine",
        },
        df,
    ) == [True, False, True, True]


def test_period() -> None:
    df = pl.DataFrame({"d1": [date(2024, 1, 1), date(2023, 12, 31), date(2024, 12, 31), None]})
    rule = {"id": "P", "check": "period", "columns": ["d1"], "action": "quarantine"}
    assert run_rule(rule, df, reporting_period=(date(2024, 1, 1), date(2024, 12, 31))) == [
        True,
        False,
        True,
        True,
    ]
    t = tpl(rule)
    compiled = compile_rules(t, ["d1"], dataset_name="ds")
    assert compiled[0].expr is None and "reporting_period" in (compiled[0].note or "")


class FakeLookup:
    def __init__(self, keys: pl.DataFrame | None) -> None:
        self.keys = keys
        self.calls: list[Any] = []

    def existing_keys(self, columns: list[str], target_filter: Any) -> pl.DataFrame | None:
        self.calls.append((columns, target_filter))
        return self.keys


def test_exists_in_target() -> None:
    t = tpl(
        {
            "id": "X",
            "check": "exists_in_target",
            "columns": ["k"],
            "params": {"expect": "absent", "target_filter": {"s": ["sold"]}},
            "action": "warn",
        }
    )
    df = pl.DataFrame({"_row_no": [1, 2], "k": ["a", "b"]})
    lookup = FakeLookup(pl.DataFrame({"k": ["a"]}))
    rules = compile_rules(t, df.columns, dataset_name="ds")
    assert rules[0].expr is None  # no lookup yet
    df2 = attach_target_lookups(df, rules, lookup)
    rules = compile_rules(t, df2.columns, dataset_name="ds")
    assert evaluate(df2, rules)["__r__X"].to_list() == [False, True]
    assert lookup.calls == [(["k"], {"s": ["sold"]})]
    no_table = attach_target_lookups(df, rules, FakeLookup(None))
    assert "__exists__X" not in no_table.columns


def test_disabled_rule_and_dataset_override() -> None:
    from rda.pipeline.dataset_config import RuleOverride

    t = tpl({"id": "R", "check": "required", "columns": ["k"], "action": "quarantine"})
    assert compile_rules(t, ["k"], dataset_name="ds", disabled_rules={"R"})[0].enabled is False
    ov = compile_rules(t, ["k"], dataset_name="ds", rule_overrides={"R": RuleOverride(action="warn")})[0]
    assert ov.action == "warn"


def _apply(rule: dict[str, Any], df: pl.DataFrame) -> tuple[pl.DataFrame, Any, list[Any]]:
    t = tpl(rule)
    df = df.with_columns(pl.int_range(1, df.height + 1).alias("_row_no"))
    rules = compile_rules(t, df.columns, dataset_name="ds", canonical_unit="sqm")
    out, outcome = apply_actions(evaluate(df, rules), rules, t, canonical_unit="sqm", factor=10.7639104167)
    return out, outcome, rules


def test_action_block() -> None:
    _, outcome, _ = _apply(
        {"id": "B", "check": "unique", "columns": ["k"], "action": "block"},
        pl.DataFrame({"k": ["a", "a", "b"]}),
    )
    assert outcome.blocked_rules == ["B"] and outcome.counts["B"] == {"passed": 1, "failed": 2}


def test_action_quarantine_with_readable_reason() -> None:
    out, outcome, rules = _apply(
        {"id": "Q", "check": "required", "columns": ["k2"], "action": "quarantine"},
        pl.DataFrame({"k": ["a", "b"], "k2": ["x", None]}),
    )
    assert outcome.quarantine_mask.to_list() == [False, True]
    assert quarantine_reasons(out, rules) == [(2, "Q", "Q failed for b")]


def test_action_flag_and_warn_keep_rows() -> None:
    out, outcome, _ = _apply(
        {"id": "F", "check": "range", "columns": ["n"], "params": {"max": 1}, "action": "flag"},
        pl.DataFrame({"k": ["a", "b"], "n": [0.5, 2.0]}),
    )
    assert outcome.quarantine_mask.to_list() == [False, False]
    assert out[FLAGS_COL].to_list() == ["", "F"]
    out, _, _ = _apply(
        {"id": "W", "check": "range", "columns": ["n"], "params": {"max": 1}, "action": "warn"},
        pl.DataFrame({"k": ["a", "b"], "n": [0.5, 2.0]}),
    )
    assert out[WARNINGS_COL].to_list() == ["", "W"]


def test_action_convert_area_to_canonical() -> None:
    rule = {
        "id": "V",
        "check": "in_set",
        "columns": ["unit"],
        "params": {"values": ["sqm"]},
        "action": "convert",
        "convert": {"function": "area_to_canonical", "fields": ["net"]},
    }
    out, outcome, _ = _apply(
        rule,
        pl.DataFrame(
            {"k": ["a", "b", "c"], "net": [1076.39104167, 50.0, 10.0], "unit": ["sqft", "sqm", "acre"]}
        ),
    )
    assert out["net"].round(2).to_list() == [100.0, 50.0, 10.0]
    assert out["unit"].to_list() == ["sqm", "sqm", "acre"]
    assert outcome.conversions == {"V": 1} and outcome.conversion_failures == {"V": 1}


def test_format_message_unknown_placeholder() -> None:
    assert format_message("Unit {unit_id} of {missing}", {"unit_id": "U1"}) == "Unit U1 of {missing}"
    assert format_message("Value {x}", {"x": None}) == "Value (empty)"
