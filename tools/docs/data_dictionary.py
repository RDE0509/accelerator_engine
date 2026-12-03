"""Write docs/data_dictionary/<template>.md from the template YAML (keeps the dictionary in step with config).

python -m tools.docs.data_dictionary
"""

from __future__ import annotations

from pathlib import Path

from rda.pipeline.template_schema import builtin_template, builtin_template_names

OUT = Path("docs/data_dictionary")


def render(name: str) -> str:
    t = builtin_template(name)
    lines = [
        f"# Data dictionary: {t.title} (`{t.name}` v{t.version})",
        "",
        t.description.strip(),
        "",
        f"- Business key: `{' + '.join(t.business_key)}`",
        f"- Rule set version: `{t.rule_set_version}`",
        "- Generated from `src/rda/pipeline/templates/"
        + f"{name}.yaml` by `python -m tools.docs.data_dictionary`.",
        "",
        "## Fields",
        "",
        "| Field | Type | Required | Description | Synonyms (examples) | Allowed values | PII (method) |",
        "|---|---|:---:|---|---|---|---|",
    ]
    for f in t.fields:
        syn = ", ".join(f.synonyms[:6]) + (" ..." if len(f.synonyms) > 6 else "")
        pii = f"{f.pii.pii_class} ({f.pii.method})" if f.pii else ""
        unit = f" Unit field: `{f.unit_field}`." if f.unit_field else ""
        ccy = f" Currency field: `{f.currency_field}`." if f.currency_field else ""
        lines.append(
            f"| `{f.name}` | {f.type} | {'yes' if f.required else ''} | {f.description}{unit}{ccy} | "
            f"{syn} | {f.allowed_values or ''} | {pii} |"
        )
    lines += ["", "## Rules", "", "| Id | Check | Fields | Action | Message |", "|---|---|---|---|---|"]
    for r in t.rules:
        cols = ", ".join(r.columns) or (r.expr or "")
        when = f" (when `{r.when}`)" if r.when else ""
        lines.append(f"| `{r.id}` | {r.check}{when} | {cols} | {r.action} | {r.message} |")
    bands = [(f.name, b) for f in t.fields for b in f.bands]
    if bands:
        lines += [
            "",
            "## Plausibility bands (flag only)",
            "",
            "| Field | Min | Max | When |",
            "|---|---:|---:|---|",
        ]
        lines += [f"| `{n}` | {b.min} | {b.max} | {b.when or ''} |" for n, b in bands]
    if t.derived:
        lines += ["", "## Derived checks", "", "| Name | Expression | Description |", "|---|---|---|"]
        lines += [f"| `{d.name}` | `{d.expr}` | {d.description} |" for d in t.derived]
    if t.glossary:
        lines += ["", "## Glossary", ""]
        lines += [f"- **{g.term}**: {g.definition} (fields: {', '.join(g.fields)})" for g in t.glossary]
    return "\n".join(lines) + "\n"


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name in builtin_template_names():
        (OUT / f"{name}.md").write_text(render(name), encoding="utf-8")
        print("wrote", OUT / f"{name}.md")


if __name__ == "__main__":
    main()
