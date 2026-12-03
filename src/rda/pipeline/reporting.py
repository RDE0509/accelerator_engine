"""Quality report (JSON + HTML). Contains counts, scores, rule results and masked PII findings only."""

from __future__ import annotations

from typing import Any

from jinja2 import Environment, select_autoescape

_HTML = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Quality report - {{ r.dataset }} - {{ r.run_id }}</title>
<style>
body{font-family:system-ui,Segoe UI,Arial,sans-serif;margin:2rem;color:#1f2933;max-width:1100px}
h1{font-size:1.5rem}h2{font-size:1.15rem;margin-top:2rem;border-bottom:1px solid #d9dee3;padding-bottom:.3rem}
table{border-collapse:collapse;width:100%;font-size:.9rem}th,td{border:1px solid #d9dee3;padding:.35rem .5rem;
text-align:left;vertical-align:top}th{background:#f3f5f7}.score{font-size:2rem;font-weight:700}
.kpis{display:flex;gap:1.5rem;flex-wrap:wrap}.kpi{border:1px solid #d9dee3;border-radius:6px;padding:.7rem 1rem}
.muted{color:#6b7785}.fail{color:#b42318;font-weight:600}
</style></head><body>
<h1>Quality report: {{ r.dataset }}</h1>
<p class="muted">Run {{ r.run_id }} &middot; template {{ r.template }} v{{ r.template_version }} &middot;
rule set {{ r.rule_set_version }} &middot; generated {{ r.generated_at }}</p>
<div class="kpis">
<div class="kpi"><div class="muted">Quality score</div><div class="score">{{ r.quality.score }}</div></div>
<div class="kpi"><div class="muted">Rows read</div><div class="score">{{ r.rows.read }}</div></div>
<div class="kpi"><div class="muted">Published</div><div class="score">{{ r.rows.published }}</div></div>
<div class="kpi"><div class="muted">Quarantined</div><div class="score">{{ r.rows.quarantined }}</div></div>
</div>
<h2>Score components</h2>
<table><tr><th>Component</th><th>Value (0-1)</th><th>Weight</th></tr>
{% for k, v in r.quality.components.items() %}<tr><td>{{ k }}</td><td>{{ v }}</td>
<td>{{ r.quality.weights[k] }}</td></tr>{% endfor %}</table>
<h2>Rule results</h2>
<table><tr><th>Rule</th><th>Check</th><th>Action</th><th>Passed</th><th>Failed</th><th>Message</th></tr>
{% for x in r.rule_results %}<tr><td>{{ x.rule_id }}</td><td>{{ x.check }}</td><td>{{ x.action }}</td>
<td>{{ x.passed }}</td><td class="{{ 'fail' if x.failed else '' }}">{{ x.failed }}</td><td>{{ x.message }}</td>
</tr>{% endfor %}</table>
<h2>Schema and drift</h2><pre>{{ r.schema_json }}</pre>
<h2>Detected units and conventions</h2><pre>{{ r.units_json }}</pre>
<h2>PII findings (masked)</h2>
<table><tr><th>Column</th><th>Class</th><th>Confidence</th><th>Confirmed</th><th>Protection</th><th>Samples</th></tr>
{% for p in r.pii %}<tr><td>{{ p.column }}</td><td>{{ p.pii_class }}</td><td>{{ p.confidence }}</td>
<td>{{ p.confirmed }}</td><td>{{ p.method }}</td><td>{{ p.masked_samples|join(', ') }}</td></tr>{% endfor %}
</table>
<p class="muted">Published data contains only protected values. Original values exist only in the raw zone.</p>
</body></html>
"""

_env = Environment(autoescape=select_autoescape(default=True, default_for_string=True))


def render_html(report: dict[str, Any]) -> str:
    import json

    r = dict(report)
    r["schema_json"] = json.dumps(report.get("schema", {}), indent=2, default=str)
    r["units_json"] = json.dumps(report.get("units", {}), indent=2, default=str)
    return _env.from_string(_HTML).render(r=r)
