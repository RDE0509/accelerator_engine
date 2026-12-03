# Template authoring guide

A template describes one dataset type: its fields, business key, rules, derived checks, PII settings and
glossary. **Adding a field, rule or template needs only YAML.** No code changes are needed.

- Built-in templates live in `src/rda/pipeline/templates/<name>.yaml`. They are registered as version rows in
  the app DB by `rda seed`.
- An Admin can register a new template or a new version through `POST /templates` (`{"yaml": "..."}` or
  `{"content": {...}}`).
- Validation: `rda.pipeline.template_schema.parse_template`. It runs on registration and lists every problem.
- Reference template: `unit_inventory.yaml`. Generated data dictionaries are in `docs/data_dictionary/`
  (`python -m tools.docs.data_dictionary`).

## Template skeleton

```yaml
name: rent_roll            # snake_case, unique
version: "1.1.0"           # bump for every change; runs record the version they used
title: Rent roll
description: ...
business_key: [property_id, unit_id, lease_start]

fields:
  - name: contracted_rent  # snake_case; becomes the target column name
    type: money            # string integer decimal date boolean area money currency_code country_code phone email
    required: false        # required fields must be mapped before validation can run
    description: Contracted rent applicable on the reporting date.
    synonyms: [rent, current rent, monthly rent]   # header matching (case/punctuation-insensitive)
    pattern: '^...$'       # optional value regex: helps recognition and the value-pattern mapping fallback
    allowed_values: rent_frequency                 # optional list name in vocab/approved_values.yaml
    currency_field: currency                       # money only: field holding the ISO 4217 code
    unit_field: area_unit                          # area only: field holding the row's area unit
    area_definition: net                           # area only: gross | net
    bands: [{min: 0, max: 1000000}]                # plausibility bands (flag only); `when:` makes them conditional
    outlier_test: mad                              # robust outlier flagging for rent/price fields
    pii: {class: person_name, method: mask, keep_last: 2}   # personal data: mask | tokenise | drop
    fuzzy_dedupe: {blocking: [], prefix_len: 2}    # near-duplicate detection on this field
    on_invalid: warn                               # action when a value cannot be parsed: warn | flag | quarantine
    null_tokens: true                              # convert N/A, '-', '' ... to null
    glossary_term: Contracted rent
```

The canonical area unit is square metres by default. Bands on area fields are written in the canonical unit,
unless the band sets `unit: sqft`.

## Rules

```yaml
rules:
  - id: RR_LEASE_ORDER          # unique, stable; shown in results, quarantine and reports
    name: Lease end after start
    check: date_order           # see table below
    columns: [lease_start, lease_end]
    params: {allow_equal: false}
    when: "unit_status = 'occupied'"   # optional SQL condition: the rule applies only to these rows
    action: quarantine          # block | quarantine | flag | warn | convert
    message: "Lease end date is not after the lease start date for unit {unit_id}."
    applies_to: ["*"]           # or a list of dataset names
```

`message` is the readable reason a reviewer sees, so write it for someone who will not read code. `{field}`
placeholders are filled from the row's **protected** values.

| Check | Columns | Params | Passes when |
|---|---|---|---|
| `required` | 1+ | – | all columns are non-null |
| `unique` | 1+ | – | the key combination appears once in the increment; nulls are left to `required` |
| `range` | 1 | `min`, `max`, `min_inclusive`, `max_inclusive`, `required` | value inside the range; null passes unless `required: true` |
| `in_set` | 1+ | `values: [...]` or `vocab: <list>` \| `iso4217` \| `iso3166` | value in the set (after alias normalisation) |
| `cross_field` | 2 | `op: < <= > >= == !=` | `left op right`; nulls pass |
| `date_order` | 2 | `allow_equal` | `start < end` (or `<=`) |
| `period` | 1 | – | date inside the dataset's `reporting_period` |
| `expr` | – | `expr: "<SQL expression>"` | the expression is true; compiled with `polars.sql_expr` and may only use template fields |
| `exists_in_target` | 1+ | `expect: absent\|present`, `target_filter: {field: [values]}` | the key is or is not already in this dataset's published table; cross-dataset lookups are out of scope |

For all value checks (`range`, `in_set`, `cross_field`, `date_order`, `period`), a value that is present
but cannot be parsed to the field's type fails the check.

**Actions:**
- `block` stops the run and nothing is published.
- `quarantine` moves the failing rows to the quarantine table.
- `flag` keeps the row and marks it in `_flags`.
- `warn` keeps the row and records the finding in `_warnings`.
- `convert` rewrites the value and logs the change. It needs a block such as
  `convert: {function: area_to_canonical, fields: [net_area, gross_area]}`. The functions are
  `area_to_canonical`, `upper_case` and `trim`. For `area_to_canonical`, the `in_set` values are replaced by
  the dataset's canonical unit.

Per dataset, an Admin can change a rule's action or switch it off (`rule_overrides` in the dataset config).
A Steward can switch rules off for one run when approving the rules; this is recorded with who and when.

## Derived checks and glossary

```yaml
derived:
  - name: rent_per_area
    expr: "contracted_rent / net_area"
    description: Contracted rent per canonical area unit.
glossary:
  - term: Contracted rent
    definition: Rent agreed in the lease that applies on the reporting date.
    fields: [contracted_rent]
pii_defaults: {person_name: mask, email: tokenise, phone: mask, national_id: tokenise, address: drop}
```

## How to...

**Add a field**
1. Add it under `fields:` with synonyms.
2. Bump `version`.
3. Register the template.

Because the published table gains a column, the engine will **block** publishing to an existing target table
with the old shape; it never alters target tables. Either publish to a new table (`target.table` in the
dataset config) or have an Admin migrate the table first.

**Add a rule**
1. Add it under `rules:`.
2. Bump `version`. The rule set version, a hash of all rules, changes automatically and is stored with every
   run.

**Add a value to an approved list**
- For everyone: edit `vocab/approved_values.yaml` (canonical value or alias).
- For one client: use `approved_values_overrides` in the dataset config.

**Add a synonym for every template**: `vocab/synonyms.yaml`.

**Tune PII detection**: `vocab/pii_patterns.yaml`, which holds name keywords, exclusions, value patterns and
checksums. Detections are candidates only; a Privacy reviewer always confirms them.

**Add a template** (for example Leases):
1. Copy `unit_inventory.yaml`.
2. Change `name`, `title`, `business_key`, fields and rules.
3. Register it, then register datasets that use it.

Check your work:

```bash
uv run python -c "from rda.pipeline.template_schema import load_template_file; from pathlib import Path; \
print(load_template_file(Path('src/rda/pipeline/templates/rent_roll.yaml')).rule_set_version)"
uv run pytest tests/unit/test_templates.py
```
