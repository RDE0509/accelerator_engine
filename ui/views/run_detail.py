"""Run details: live status and stage timeline, profile, approvals (by role), results, downloads, lineage."""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
from api import AIRFLOW_URL, OPENMETADATA_URL
from common import ACTIVE, STAGES, api, call, fmt_int, has, lineage_dot, state_badge, state_label

IGNORE = "(ignore column)"


def _pick_run(client: Any) -> str | None:
    runs = call(lambda: client.get("/runs", limit=200)) or []
    if not runs:
        st.info("No runs yet.")
        return None
    labels = {
        r[
            "id"
        ]: f"{r.get('dataset')} · {state_label(r['state'])} · {r['created_at'][:16].replace('T', ' ')} · {r['id'][:8]}"
        for r in runs
    }
    selected = st.session_state.get("selected_run")
    ids = list(labels)
    if selected and selected not in labels:
        ids.insert(0, selected)
        labels[selected] = selected
    idx = ids.index(selected) if selected in ids else 0
    run_id = st.selectbox("Run", ids, index=idx, format_func=lambda i: labels[i])
    st.session_state["selected_run"] = run_id
    return run_id


def render() -> None:
    st.title("🧾 Run details & approvals")
    client = api()
    run_id = _pick_run(client)
    if not run_id:
        return
    _status(run_id)
    run = call(lambda: client.get(f"/runs/{run_id}"))
    if not run:
        return
    tabs = st.tabs(["🔎 Profile", "✍️ Approvals", "📊 Results & downloads", "🕸️ Lineage"])
    with tabs[0]:
        _profile(client, run)
    with tabs[1]:
        _approvals(client, run)
    with tabs[2]:
        _results(client, run)
    with tabs[3]:
        _lineage(client, run)


@st.fragment(run_every=4)
def _status(run_id: str) -> None:
    client = api()
    run = call(lambda: client.get(f"/runs/{run_id}"))
    if not run:
        return
    head = st.columns([3, 2, 2, 2, 2, 2])
    with head[0]:
        st.markdown(f"### {run.get('dataset')}")
        state_badge(run["state"])
    head[1].metric("Rows read", fmt_int(run.get("rows_read")))
    head[2].metric("Published", fmt_int(run.get("rows_published")))
    head[3].metric("Quarantined", fmt_int(run.get("rows_quarantined")))
    head[4].metric(
        "Quality score", "—" if run.get("quality_score") is None else f"{run['quality_score']:.1f}"
    )
    head[5].metric("Trigger", run.get("trigger") or "—")
    if run.get("reason"):
        (st.error if run["state"] in ("failed", "blocked") else st.info)(run["reason"])
    done = {s["stage"]: s for s in run.get("stages", []) if s["status"] != "started"}
    started = {s["stage"] for s in run.get("stages", []) if s["status"] == "started"}
    cols = st.columns(len(STAGES))
    for col, stage in zip(cols, STAGES, strict=True):
        s = done.get(stage)
        if s:
            icon = {"succeeded": "✅", "waiting": "✋", "failed": "❌", "blocked": "⛔"}.get(s["status"], "•")
            col.markdown(
                f"{icon} **{stage}**  \n<small>{s['status']}"
                f"{' · ' + fmt_int(s.get('rows_out')) + ' rows' if s.get('rows_out') is not None else ''}</small>",
                unsafe_allow_html=True,
            )
        elif stage in started:
            col.markdown(f"⏳ **{stage}**  \n<small>running</small>", unsafe_allow_html=True)
        else:
            col.markdown(f"◻️ {stage}  \n<small>not run</small>", unsafe_allow_html=True)
    meta = []
    if run.get("file_name"):
        meta.append(f"file `{run['file_name']}`")
    if run.get("watermark_from") or run.get("watermark_to"):
        meta.append(f"watermark `{run.get('watermark_from') or '∅'}` → `{run.get('watermark_to') or '∅'}`")
    if run.get("malware_signature_version"):
        meta.append(f"malware scan `{run['malware_signature_version']}`")
    if run.get("template_version"):
        meta.append(f"template `{run['template_version']}` · rules `{run.get('rule_set_version')}`")
    if run.get("tokenisation_key_id"):
        meta.append(f"token key `{run['tokenisation_key_id']}`")
    st.caption(" · ".join(meta) + f" · [Airflow DAG]({AIRFLOW_URL}/dags/rda__{run.get('dataset')}/grid)")
    if run["state"] not in ACTIVE and st.session_state.get(f"_last_state_{run_id}") in ACTIVE:
        st.session_state[f"_last_state_{run_id}"] = run["state"]
        st.rerun()  # refresh the tabs once the run settles
    st.session_state[f"_last_state_{run_id}"] = run["state"]


# ---- profile ----------------------------------------------------------------------------------------------


def _get_profile(client: Any, run_id: str) -> dict[str, Any] | None:
    key = f"_profile_{run_id}"
    if key not in st.session_state:
        try:
            st.session_state[key] = client.get(f"/runs/{run_id}/profile")
        except Exception:
            return None
    prof: dict[str, Any] = st.session_state[key]
    return prof


def _profile(client: Any, run: dict[str, Any]) -> None:
    prof = _get_profile(client, run["id"])
    if not prof:
        st.info("The profile is written when the profile stage finishes.")
        return
    t, q = prof["template"], prof["quality"]
    c = st.columns(4)
    c[0].metric(
        "Recognised template",
        t["recognised"],
        "matches config" if t["matches_config"] else "differs from config",
    )
    c[1].metric("Rows", fmt_int(prof["rows"]))
    c[2].metric("Quality score", f"{q['score']:.1f}")
    c[3].metric("Unmapped columns", len(prof["mapping"]["unmapped_columns"]))
    left, right = st.columns([1, 1])
    with left:
        st.markdown(
            "**Quality components** (weights: "
            + ", ".join(f"{k} {v:g}" for k, v in q["weights"].items())
            + ")"
        )
        st.bar_chart(pd.Series({k: v * 100 for k, v in q["components"].items()}), height=220)
    with right:
        st.markdown("**Template recognition**")
        st.dataframe(
            pd.DataFrame(t["scores"])[
                ["template", "score", "mapped_fields", "required_found", "required_total"]
            ],
            hide_index=True,
            width="stretch",
            column_config={"score": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.2f")},
        )
    st.markdown("**Columns** (samples are always masked for personal data)")
    cols = pd.DataFrame(
        [
            {
                "column": c["column"],
                "original header": c.get("original_header"),
                "mapped field": c.get("mapped_field"),
                "type": c.get("inferred_type"),
                "type fit": c.get("type_fit"),
                "null %": c.get("null_pct"),
                "distinct": c.get("distinct_count"),
                "top values": ", ".join(
                    str(v.get("value") if isinstance(v, dict) else v) for v in (c.get("top_values") or [])[:3]
                ),
            }
            for c in prof["columns"]
        ]
    )
    st.dataframe(cols, hide_index=True, width="stretch")
    if prof.get("pii_candidates"):
        st.markdown("**Personal-data candidates**")
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        k: p.get(k)
                        for k in ("column", "field", "pii_class", "confidence", "method", "evidence")
                    }
                    | {"masked samples": ", ".join(p.get("masked_samples") or [])}
                    for p in prof["pii_candidates"]
                ]
            ),
            hide_index=True,
            width="stretch",
        )
    dup = prof.get("duplicates") or {}
    units = [u for u in prof.get("units") or [] if u.get("mixed")]
    with st.expander("Duplicates, units, outliers, invalid values"):
        st.json(
            {
                "duplicates": dup,
                "mixed_units": units,
                "outliers": prof.get("outliers"),
                "invalid_values": {k: v for k, v in (prof.get("invalid_values") or {}).items() if v},
            },
            expanded=False,
        )


# ---- approvals --------------------------------------------------------------------------------------------


def _approvals(client: Any, run: dict[str, Any]) -> None:
    a = run.get("approvals") or {}
    c = st.columns(3)
    for col, kind, who in (
        (c[0], "mapping", "Steward"),
        (c[1], "pii", "Privacy reviewer"),
        (c[2], "rules", "Steward"),
    ):
        col.markdown(
            f"{'✅' if a.get(kind) else '⏳'} **{kind.upper() if kind == 'pii' else kind.capitalize()}** · {who}"
        )
    history = call(lambda: client.get(f"/runs/{run['id']}/approvals")) or []
    if history:
        with st.expander(f"Approval history ({len(history)})"):
            st.dataframe(
                pd.DataFrame(
                    [
                        {
                            "kind": h["kind"],
                            "by": h["approved_by"],
                            "at": h["created_at"][:19],
                            "carried from run": h.get("carried_from_run_id") or "",
                            "comment": h.get("comment") or "",
                        }
                        for h in history
                    ]
                ),
                hide_index=True,
                width="stretch",
            )
    state = run["state"]
    if state == "failed" and has("admin", "steward"):
        st.warning("The run failed. Retrying keeps the same run id and replaces only this run's own rows.")
        if st.button("Retry run", type="primary"):
            if call(lambda: client.post(f"/runs/{run['id']}/retry"), success="Retry started"):
                st.rerun()
    if state == "blocked" and (run.get("reason") or "").startswith("Publish gate") and has("steward"):
        st.warning(
            "The publish gate stopped this run. A Steward may publish anyway with a written reason (audited)."
        )
        with st.form("override"):
            reason = st.text_area("Reason (at least 10 characters)")
            if st.form_submit_button("Override the gate and publish", type="primary"):
                if call(
                    lambda: client.post(f"/runs/{run['id']}/override", json={"reason": reason}),
                    success="Override recorded",
                ):
                    st.rerun()
    if state != "awaiting_approval":
        if state not in ("failed", "blocked"):
            st.info("Approvals are given while the run is **awaiting approval**.")
        return
    prof = _get_profile(client, run["id"])
    if not prof:
        return
    if has("steward"):
        _mapping_form(client, run, prof, done=bool(a.get("mapping")))
        _rules_form(client, run, prof, done=bool(a.get("rules")))
    if has("privacy_reviewer"):
        _pii_form(client, run, prof, done=bool(a.get("pii")))
    if not has("steward", "privacy_reviewer"):
        st.info("Only a Steward (mapping, rules) or a Privacy reviewer (personal data) can approve.")


def _template_fields(client: Any, template: str) -> list[str]:
    key = f"_tpl_{template}"
    if key not in st.session_state:
        st.session_state[key] = client.get(f"/templates/{template}")
    return [f["name"] for f in st.session_state[key]["content"]["fields"]]


def _mapping_form(client: Any, run: dict[str, Any], prof: dict[str, Any], done: bool) -> None:
    st.subheader("1 · Column mapping" + (" ✅" if done else ""))
    fields = _template_fields(client, prof["template"]["configured"])
    headers = {c["column"]: c.get("original_header") for c in prof["columns"]}
    proposed = {i["source_column"]: i for i in prof["mapping"]["items"]}
    rows = []
    for col in headers:
        item = proposed.get(col, {})
        rows.append(
            {
                "source column": col,
                "original header": headers[col],
                "field": item.get("field") or IGNORE,
                "confidence": item.get("confidence"),
                "needs check": bool(item.get("needs_confirmation")),
            }
        )
    if prof["mapping"].get("missing_required"):
        st.warning("Required fields not found: " + ", ".join(prof["mapping"]["missing_required"]))
    edited = st.data_editor(
        pd.DataFrame(rows),
        hide_index=True,
        width="stretch",
        key=f"map_{run['id']}",
        disabled=["source column", "original header", "confidence", "needs check"],
        column_config={
            "field": st.column_config.SelectboxColumn(
                "template field", options=[IGNORE, *fields], required=True
            ),
            "confidence": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.2f"),
        },
    )
    comment = st.text_input("Comment (optional)", key=f"map_c_{run['id']}")
    if st.button("Approve mapping", type="primary", key=f"map_b_{run['id']}"):
        mapping = {
            r["source column"]: (None if r["field"] == IGNORE else r["field"])
            for r in edited.to_dict("records")
        }
        if call(
            lambda: client.post(
                f"/runs/{run['id']}/approvals/mapping", json={"mapping": mapping, "comment": comment or None}
            ),
            success="Mapping approved",
        ):
            st.rerun()


def _rules_form(client: Any, run: dict[str, Any], prof: dict[str, Any], done: bool) -> None:
    st.subheader("2 · Rules" + (" ✅" if done else ""))
    key = f"_tpl_{prof['template']['configured']}"
    if key not in st.session_state:
        st.session_state[key] = client.get(f"/templates/{prof['template']['configured']}")
    rules = st.session_state[key]["content"].get("rules", [])
    st.dataframe(
        pd.DataFrame(
            [
                {"id": r["id"], "name": r.get("name"), "check": r.get("check"), "action": r.get("action")}
                for r in rules
            ]
        ),
        hide_index=True,
        width="stretch",
    )
    disabled = st.multiselect(
        "Switch off for this run (optional)", [r["id"] for r in rules], key=f"rules_d_{run['id']}"
    )
    comment = st.text_input("Comment (optional)", key=f"rules_c_{run['id']}")
    if st.button("Approve rules", type="primary", key=f"rules_b_{run['id']}"):
        if call(
            lambda: client.post(
                f"/runs/{run['id']}/approvals/rules",
                json={"disabled_rules": disabled, "comment": comment or None},
            ),
            success="Rules approved",
        ):
            st.rerun()


def _pii_form(client: Any, run: dict[str, Any], prof: dict[str, Any], done: bool) -> None:
    st.subheader("3 · Personal data" + (" ✅" if done else ""))
    st.caption(
        "Confirm each candidate and choose how it is protected. Unconfirmed columns are never published."
    )
    rows = [
        {
            "column": p["column"],
            "class": p.get("pii_class"),
            "confidence": p.get("confidence"),
            "samples (masked)": ", ".join(p.get("masked_samples") or []),
            "confirmed": True,
            "method": p.get("method") or "mask",
            "keep last": p.get("keep_last") or 4,
        }
        for p in prof.get("pii_findings") or prof.get("pii_candidates") or []
    ]
    if not rows:
        st.info("No personal data was detected. Confirm 'none' to continue (a reviewer must still sign off).")
    edited = st.data_editor(
        pd.DataFrame(
            rows,
            columns=["column", "class", "confidence", "samples (masked)", "confirmed", "method", "keep last"],
        ),
        hide_index=True,
        width="stretch",
        key=f"pii_{run['id']}",
        num_rows="dynamic",
        disabled=["confidence", "samples (masked)"],
        column_config={
            "method": st.column_config.SelectboxColumn(options=["mask", "tokenise", "drop"], required=True),
            "keep last": st.column_config.NumberColumn(min_value=0, max_value=10, step=1),
            "confidence": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.2f"),
            "confirmed": st.column_config.CheckboxColumn(default=True),
        },
    )
    comment = st.text_input("Comment (optional)", key=f"pii_c_{run['id']}")
    if st.button("Confirm personal data", type="primary", key=f"pii_b_{run['id']}"):
        decisions = []
        for r in edited.to_dict("records"):
            if not r.get("column"):
                continue
            d: dict[str, Any] = {
                "column": r["column"],
                "confirmed": bool(r.get("confirmed")),
                "method": r.get("method") or "mask",
            }
            if r.get("class"):
                d["pii_class"] = r["class"]
            if d["method"] == "mask" and r.get("keep last") is not None and not pd.isna(r["keep last"]):
                d["keep_last"] = int(r["keep last"])
            decisions.append(d)
        if call(
            lambda: client.post(
                f"/runs/{run['id']}/approvals/pii", json={"decisions": decisions, "comment": comment or None}
            ),
            success="Personal data confirmed",
        ):
            st.rerun()


# ---- results ----------------------------------------------------------------------------------------------


def _results(client: Any, run: dict[str, Any]) -> None:
    res = call(lambda: client.get(f"/runs/{run['id']}/results"))
    if not res:
        return
    rr = pd.DataFrame(res["rule_results"])
    if not rr.empty:
        st.markdown("**Rule results**")
        rr["outcome"] = rr.apply(
            lambda r: (
                "✅ pass"
                if r["failed"] == 0
                else ("⚠️ " if r["action"] in ("warn", "flag") else "❌ ") + f"{r['failed']} failed"
            ),
            axis=1,
        )
        st.dataframe(
            rr[
                [
                    "rule_id",
                    "rule_name",
                    "check",
                    "action",
                    "enabled",
                    "passed",
                    "failed",
                    "outcome",
                    "message",
                ]
            ],
            hide_index=True,
            width="stretch",
        )
        failing = rr[rr["failed"] > 0].set_index("rule_id")["failed"]
        if not failing.empty:
            st.bar_chart(failing, height=200)
    else:
        st.info("Rule results appear after the validate stage.")
    q = res.get("quarantine") or {}
    c = st.columns(3)
    c[0].metric("Quarantined rows", fmt_int(q.get("rows")))
    if q.get("reject_file") and has("admin", "steward", "privacy_reviewer"):
        data = call(lambda: client.get_bytes(f"/runs/{run['id']}/quarantine"))
        if data:
            c[1].download_button(
                "⬇️ Reject file (CSV)", data, file_name=f"reject_{run['id']}.csv", mime="text/csv"
            )
    if res.get("reports"):
        st.markdown("**Reports**")
        cols = st.columns(len(res["reports"]))
        for col, name in zip(cols, res["reports"], strict=True):
            body = call(lambda n=name: client.get_bytes(f"/runs/{run['id']}/reports/{n}"))
            if body:
                col.download_button(f"⬇️ {name}", body, file_name=name, key=f"dl_{name}_{run['id']}")
        if "quality_report.html" in res["reports"]:
            with st.expander("Quality report", expanded=False):
                html = client.get_bytes(f"/runs/{run['id']}/reports/quality_report.html").decode(
                    "utf-8", "replace"
                )
                components.html(html, height=700, scrolling=True)
    if run["state"] == "succeeded":
        st.success(
            f"Published {fmt_int(run.get('rows_published'))} row(s). See **Target tables (clean data)**."
        )


# ---- lineage ----------------------------------------------------------------------------------------------


def _lineage(client: Any, run: dict[str, Any]) -> None:
    edges = call(lambda: client.get(f"/runs/{run['id']}/lineage")) or []
    if edges:
        st.graphviz_chart(lineage_dot(edges), width="stretch")
    else:
        st.info("Lineage is recorded as stages run.")
    events = call(lambda: client.get(f"/runs/{run['id']}/openlineage")) or []
    st.markdown(
        f"**OpenLineage events** · {len(events)} (job namespace `rda`: one job for the run, one per stage)"
    )
    if events:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "time": e["eventTime"][:19].replace("T", " "),
                        "job": e["job"]["name"],
                        "event": e["eventType"],
                        "inputs": ", ".join(f"{i['namespace']}/{i['name']}" for i in e.get("inputs", [])),
                        "outputs": ", ".join(f"{o['namespace']}/{o['name']}" for o in e.get("outputs", [])),
                    }
                    for e in events
                ]
            ),
            hide_index=True,
            width="stretch",
        )
        complete = [
            e for e in events if e["job"]["name"] == run.get("dataset") and e["eventType"] == "COMPLETE"
        ]
        if complete:
            published = next((o for o in complete[-1]["outputs"] if ".published." in o["name"]), None)
            if published and "columnLineage" in published.get("facets", {}):
                st.markdown(
                    "**Column lineage** (source column → published field; 🕶️ = protected personal data)"
                )
                rows = []
                for field, spec in published["facets"]["columnLineage"]["fields"].items():
                    for i in spec["inputFields"]:
                        t = (i.get("transformations") or [{}])[0]
                        rows.append(
                            {
                                "source column": i["field"],
                                "published field": field,
                                "transformation": ("🕶️ " if t.get("masking") else "")
                                + (t.get("description") or t.get("subtype") or ""),
                            }
                        )
                st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        st.download_button(
            "⬇️ OpenLineage events (JSON)",
            json.dumps(events, indent=2),
            file_name=f"openlineage_{run['id']}.json",
        )
    if OPENMETADATA_URL and run.get("dataset"):
        st.markdown(
            f"Open in **OpenMetadata**: [pipeline `rda-{run['dataset']}`]({OPENMETADATA_URL}/pipeline/rda_airflow.rda-{run['dataset']}) · "
            f"[lineage explorer]({OPENMETADATA_URL}/explore/tables)"
        )
