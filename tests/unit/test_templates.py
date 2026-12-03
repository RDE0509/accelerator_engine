"""Template validator: accepts the built-in templates, rejects broken ones with a clear reason."""

from __future__ import annotations

import copy
from typing import Any

import pytest
import yaml

from rda.core.errors import ConfigError
from rda.pipeline.template_schema import (
    TEMPLATES_DIR,
    builtin_template,
    builtin_template_names,
    parse_template,
)


def _unit_inventory() -> dict[str, Any]:
    return yaml.safe_load((TEMPLATES_DIR / "unit_inventory.yaml").read_text(encoding="utf-8"))


def test_four_templates_exist() -> None:
    assert builtin_template_names() == ["bookings", "property_master", "rent_roll", "unit_inventory"]


@pytest.mark.parametrize("name", ["unit_inventory", "property_master", "rent_roll", "bookings"])
def test_builtin_templates_validate(name: str) -> None:
    tpl = builtin_template(name)
    assert tpl.business_key
    assert tpl.rules
    assert tpl.rule_set_version.startswith(f"{name}-")


def test_unit_inventory_reference_template_content() -> None:
    tpl = builtin_template("unit_inventory")
    assert tpl.business_key == ["property_id", "unit_id"]
    checks = {r.check for r in tpl.rules}
    assert {"unique", "required", "cross_field", "in_set", "range", "exists_in_target"} <= checks
    actions = {r.id: r.action for r in tpl.rules}
    assert actions["UI_UNIT_UNIQUE"] == "block"
    assert actions["UI_NET_LE_GROSS"] == "flag"
    assert actions["UI_AREA_ONE_UNIT"] == "convert"
    assert actions["UI_STATUS_APPROVED"] == "warn"
    assert tpl.field("net_area").area_definition == "net"
    assert tpl.field("gross_area").bands


def test_business_keys_match_proposal() -> None:
    assert builtin_template("property_master").business_key == ["property_id"]
    assert builtin_template("rent_roll").business_key == ["property_id", "unit_id", "lease_start"]
    assert builtin_template("bookings").business_key == ["booking_id"]


def test_pii_settings_on_personal_fields() -> None:
    assert builtin_template("bookings").field("buyer_name").pii.method == "mask"
    assert builtin_template("bookings").field("buyer_email").pii.method == "tokenise"
    assert builtin_template("bookings").field("buyer_address").pii.method == "drop"
    assert builtin_template("rent_roll").field("tenant_phone").pii.pii_class == "phone"


def _break(mutator) -> dict[str, Any]:  # type: ignore[no-untyped-def]
    data = copy.deepcopy(_unit_inventory())
    mutator(data)
    return data


BROKEN = {
    "unknown field in rule": lambda d: d["rules"][0].update(columns=["nope"]),
    "duplicate field": lambda d: d["fields"].append(copy.deepcopy(d["fields"][0])),
    "unknown business key": lambda d: d.update(business_key=["ghost"]),
    "bad check type": lambda d: d["rules"][0].update(check="magic"),
    "bad action": lambda d: d["rules"][0].update(action="delete"),
    "convert without block": lambda d: d["rules"].append(
        {
            "id": "X",
            "name": "x",
            "check": "in_set",
            "columns": ["area_unit"],
            "params": {"values": ["sqm"]},
            "action": "convert",
            "message": "m",
        }
    ),
    "range without bounds": lambda d: d["rules"].append(
        {
            "id": "R",
            "name": "r",
            "check": "range",
            "columns": ["floor_number"],
            "action": "flag",
            "message": "m",
        }
    ),
    "expression does not compile": lambda d: d["derived"].append({"name": "x", "expr": "list_price /// )"}),
    "expression uses unknown field": lambda d: d["derived"].append({"name": "x", "expr": "ghost * 2"}),
    "unknown vocabulary": lambda d: d["fields"][3].update(allowed_values="no_such_list"),
    "bad regex": lambda d: d["fields"][0].update(pattern="(unclosed"),
    "non snake_case field": lambda d: d["fields"][0].update(name="Property ID"),
    "unknown key": lambda d: d.update(surprise=True),
    "restrict is not a method": lambda d: d["fields"][0].update(
        pii={"class": "person_name", "method": "restrict"}
    ),
}


@pytest.mark.parametrize("case", sorted(BROKEN))
def test_broken_templates_are_rejected(case: str) -> None:
    with pytest.raises(ConfigError) as exc:
        parse_template(_break(BROKEN[case]))
    assert "Template" in str(exc.value)


def test_rule_set_version_changes_with_rules() -> None:
    a = parse_template(_unit_inventory())
    data = _unit_inventory()
    data["rules"][0]["message"] = "changed"
    b = parse_template(data)
    assert a.rule_set_version != b.rule_set_version
    assert a.content_hash != b.content_hash


def test_adding_a_field_and_rule_needs_only_yaml() -> None:
    data = _unit_inventory()
    data["fields"].append({"name": "view", "type": "string", "synonyms": ["view", "outlook"]})
    data["rules"].append(
        {
            "id": "UI_VIEW_REQUIRED",
            "name": "view present",
            "check": "required",
            "columns": ["view"],
            "action": "warn",
            "message": "No view given.",
        }
    )
    tpl = parse_template(data)
    assert "view" in tpl.field_names
