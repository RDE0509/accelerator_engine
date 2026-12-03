#!/usr/bin/env bash
# Request collection: the full API flow with curl. Run from the repository root after `make up && make seed`.
#   bash docs/api_requests.sh            # uses .env and data/demo_users.json
# Every call prints its JSON; read it top to bottom as the API tutorial.
set -euo pipefail
API=${API:-http://localhost:8000}
source .env
j() { python -c "import sys,json;d=json.load(sys.stdin);print(eval(sys.argv[1]))" "$1"; }
pw() { python -c "import json;print(json.load(open('data/demo_users.json'))['$1'])"; }
tok() { curl -fsS -X POST "$API/auth/token" -d "username=$1&password=$2" | j "d['access_token']"; }
ADMIN=$(tok "$RDA_ADMIN_USER" "$RDA_ADMIN_PASSWORD"); STEWARD=$(tok steward "$(pw steward)")
PRIVACY=$(tok privacy "$(pw privacy)"); VIEWER=$(tok viewer "$(pw viewer)")
H() { echo "Authorization: Bearer $1"; }
JSON="content-type: application/json"; mkdir -p data
S=$(date +%s)   # suffix so the script can run more than once

echo "== who am I, templates, datasets (any role)"
curl -fsS "$API/users/me" -H "$(H "$VIEWER")"; echo
curl -fsS "$API/templates" -H "$(H "$VIEWER")" | j "[t['name'] for t in d]"
curl -fsS "$API/datasets" -H "$(H "$VIEWER")" | j "[x['name'] for x in d]"

echo "== Admin: create a user, register a connection and a dataset"
curl -sS -X POST "$API/users" -H "$(H "$ADMIN")" -H "$JSON" \
  -d '{"username":"analyst_'"$S"'","password":"a-long-demo-password","roles":["viewer"]}'; echo
curl -sS -X POST "$API/connections" -H "$(H "$ADMIN")" -H "$JSON" -d "{\"name\":\"demo_source_$S\",\"kind\":\"postgresql\",
  \"host\":\"postgres-source\",\"port\":5432,\"database\":\"rda_demo\",\"username\":\"rda_reader\",
  \"password\":\"$RDA_SOURCE_READER_PASSWORD\"}"; echo
curl -sS -X POST "$API/datasets" -H "$(H "$ADMIN")" -H "$JSON" -d '{"name":"rent_roll_upload_'"$S"'","config":{
  "source":{"kind":"file"},"template":"rent_roll","currency":"INR",
  "reporting_period":{"start":"2024-01-01","end":"2024-12-31"},
  "notifications":{"emails":["data-team@example.com"]}}}' | j "d['name'], d['config_version']"

echo "== Steward: upload a file increment"
RUN=$(curl -fsS -X POST "$API/datasets/rent_roll_upload_$S/runs/upload" -H "$(H "$STEWARD")" \
  -F "file=@data/synthetic/rent_roll/messy_1.csv" | j "d['id']")
echo "run $RUN"
for _ in $(seq 1 120); do
  STATE=$(curl -fsS "$API/runs/$RUN" -H "$(H "$VIEWER")" | j "d['state']")
  [[ "$STATE" == awaiting_approval || "$STATE" == blocked || "$STATE" == failed ]] && break; sleep 2
done
echo "state: $STATE"

echo "== profile (masked samples), mapping proposal, PII candidates"
curl -fsS "$API/runs/$RUN/profile" -H "$(H "$STEWARD")" > data/rda_profile.json
python -c "import json;p=json.load(open('data/rda_profile.json'));print('recognised:',p['template']['recognised'],
'| score:',p['quality']['score'],'| unmapped:',p['mapping']['unmapped_columns'],
'| pii:',[(x['column'],x['pii_class'],x['masked_samples'][:1]) for x in p['pii_findings']])"

echo "== approvals: mapping + rules (Steward), PII (Privacy reviewer)"
MAPPING=$(python -c "import json;p=json.load(open('data/rda_profile.json'));print(json.dumps({'mapping':{i['source_column']:i['field'] for i in p['mapping']['items']}}))")
DECISIONS=$(python -c "import json;p=json.load(open('data/rda_profile.json'));print(json.dumps({'decisions':[{'column':f['column'],'confirmed':True} for f in p['pii_findings']]}))")
curl -fsS -X POST "$API/runs/$RUN/approvals/mapping" -H "$(H "$STEWARD")" -H "$JSON" -d "$MAPPING" | j "d['kind']"
curl -fsS -X POST "$API/runs/$RUN/approvals/pii" -H "$(H "$PRIVACY")" -H "$JSON" -d "$DECISIONS" | j "d['kind']"
curl -fsS -X POST "$API/runs/$RUN/approvals/rules" -H "$(H "$STEWARD")" -H "$JSON" -d '{"disabled_rules":[]}' | j "d['kind']"
for _ in $(seq 1 120); do
  STATE=$(curl -fsS "$API/runs/$RUN" -H "$(H "$VIEWER")" | j "d['state']")
  [[ "$STATE" == succeeded || "$STATE" == blocked || "$STATE" == failed ]] && break; sleep 2
done
echo "state: $STATE"

echo "== results, quarantine reject file, reports, lineage, catalog"
curl -fsS "$API/runs/$RUN/results" -H "$(H "$VIEWER")" | j "d['quarantine'], [(r['rule_id'], r['failed']) for r in d['rule_results'] if r['failed']]"
curl -fsS "$API/runs/$RUN/quarantine" -H "$(H "$STEWARD")" | head -3
curl -fsS "$API/runs/$RUN/reports/quality_report.json" -H "$(H "$VIEWER")" | j "d['rows'], d['quality']['score']"
curl -fsS "$API/runs/$RUN/lineage" -H "$(H "$VIEWER")" | j "[(e['from_kind'], e['to_kind']) for e in d]"
curl -fsS "$API/catalog/rent_roll_upload_$S" -H "$(H "$VIEWER")" | j "d['target_table'], d['latest_quality_score']"

echo "== publish gate override (only if the gate stopped the run)"
if [[ "$STATE" == blocked ]]; then
  curl -sS -X POST "$API/runs/$RUN/override" -H "$(H "$STEWARD")" -H "$JSON" \
    -d '{"reason":"Reviewed with the data owner; known source issue."}'; echo
fi

echo "== database source run (incremental by watermark)"
# 202 with the new run, or 409 if the dataset already has an active run (one active run per dataset)
curl -sS -X POST "$API/datasets/units_db/runs" -H "$(H "$STEWARD")"; echo

echo "== retry a failed run (same run id): POST /runs/{id}/retry"
echo "== raw file read (Admin / Privacy reviewer only, audited)"
curl -fsS "$API/runs/$RUN/raw" -H "$(H "$PRIVACY")" | head -2
echo "== audit log (Admin / Privacy reviewer)"
curl -fsS "$API/audit?limit=10" -H "$(H "$ADMIN")" | j "[(a['action'], a['username'], a['outcome']) for a in d]"
echo "== a viewer cannot download quarantine (403):"
curl -s -o /dev/null -w "%{http_code}\n" "$API/runs/$RUN/quarantine" -H "$(H "$VIEWER")"
