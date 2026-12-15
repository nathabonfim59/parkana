#!/usr/bin/env bash
# Exercise Grafana's real panels, permissions, dashboards and alert evaluator.
# Run from the repository root on a disposable host with Chromium installed.
# --no-build uses the local app dist/ and PARKANA_APM_IMAGE.
# Set PARKANA_APM_SHOTS to an existing directory to capture both Grafana themes.
set -euo pipefail
pid=
started=
tmp=
session=
cleanup() {
  local status=$?
  if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi
  if [[ -n $session ]]; then
    if ((status)); then browser eval 'document.body.innerText.slice(-1300)' || true; fi
    browser close || true
  fi
  if [[ -n $started ]]; then
    compose down -t 2 --volumes || exit 1
  fi
  if [[ -n $tmp ]]; then rm -rf -- "$tmp"; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

project=apm-e2e-$$-$RANDOM
export GRAFANA_HTTP_PORT=${GRAFANA_HTTP_PORT:-$((62000 + RANDOM % 3000))}
base=http://127.0.0.1:$GRAFANA_HTTP_PORT
app=$base/a/parkana-apm-app
container=${CONTAINER:-docker}
cli=("$container" compose)
if [[ $container == podman ]]; then cli=(podman-compose); fi
args=(-p "$project" -f deploy/compose/apm.yaml)
compose() { timeout 600s "${cli[@]}" "${args[@]}" "$@"; }
browser() { timeout 30s agent-browser --session "$session" "$@"; }
click() { browser wait --text "$1" >/dev/null; browser find text "$1" click --exact; }
admin() { curl --max-time 8 -fsS -u "admin:$password" -H 'Content-Type: application/json' "$base/api/$1" "${@:2}"; }
wait_for() {
  local end=$((SECONDS + $1))
  shift
  until "$@"; do
    if ((SECONDS >= end)); then echo "Timeout waiting for $1" >&2; return 1; fi
    sleep 2
  done
}
ready() {
  admin health 2>/dev/null | jq -e '.version == "13.3.0"' >/dev/null &&
    admin plugins/parkana-apm-app/settings | jq -e '.enabled' >/dev/null &&
    admin datasources/uid/parkana/health | jq -e '.status=="OK"' >/dev/null
}
login() {
  local role=$1 id
  id=$(admin admin/users -d "{\"login\":\"$role\",\"name\":\"$role\",\"email\":\"$role@example.com\",\"password\":\"$password\"}" | jq -er .id)
  admin "org/users/$id" -X PATCH -d "{\"role\":\"$role\"}"
  browser open "$base/login"
  browser eval "fetch('/login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({user:'$role',password:'$password'})}).then(r=>r.ok)" | grep -qx true
  browser open "$app/services"
  browser wait --fn "window.grafanaBootData?.user.orgRole === '$role'"
  timeout 150s bash grafana/parkana-app/scripts/smoke-panels.sh "$session" "$base"
  echo "PASS $role panel checks"
}
push() {
  local ms=$(($(date +%s%3N) - $1 * 60000))
  compose exec -T parkana curl -fsS -H 'Content-Type: application/json' -d "{
    \"streams\":[{\"stream\":{\"service_name\":\"test-cart\",\"level\":\"error\"},
    \"values\":[[\"${ms}000000\",\"payment failed in 425 ms\"],[\"$((ms+1))000000\",\"payment failed in 447 ms\"]]}]}" \
    http://127.0.0.1:3100/loki/api/v1/push
}
sample_visible() {
  compose exec -T parkana curl -fsSG --data-urlencode 'query={service_name="test-cart"}' \
    --data-urlencode "start=$(($(date +%s) - 3600))000000000" \
    --data-urlencode "end=$(date +%s)000000000" http://127.0.0.1:3100/loki/api/v1/query_range |
    jq -e '.data.result | length > 0' >/dev/null
}
rule_state() {
  admin 'prometheus/grafana/api/v1/rules?datasource_uid=parkana' |
    jq -e --arg state "$1" --arg uid "$uid" '.data.groups[].rules[] | select(.uid==$uid) | .health=="ok" and .state==$state' >/dev/null
}
capture_pages() {
  local theme
  for theme in light dark; do
    browser open "$app/alerts?theme=$theme"
    browser wait --fn 'Array.from(document.querySelectorAll(".rule-value strong")).some(el=>el.textContent==="447")'
    browser screenshot "$PARKANA_APM_SHOTS/m4-alerts-$theme.png"
    browser open "$app/saved?theme=$theme"
    browser wait --text 'Query details'
    browser find role button click --name 'Query details' --exact
    browser wait --text 'Services · test-cart'
    browser screenshot "$PARKANA_APM_SHOTS/m4-saved-$theme.png"
    browser open "$app/services?theme=$theme"
    browser wait '[role=cell] a'
    browser wait --fn 'document.querySelectorAll("[role=cell] a").length >= 6'
    browser screenshot "$PARKANA_APM_SHOTS/m4-services-$theme.png"
    browser open "$app/logs?service=test-cart&theme=$theme"
    browser wait '[role=listitem][data-index]'
    browser find role button click --name More --exact
    browser wait --text 'Copy LogQL'
    browser screenshot "$PARKANA_APM_SHOTS/m4-logs-$theme.png"
    browser press Escape
    click 'Create alert'
    browser wait '#rule-name'
    browser screenshot "$PARKANA_APM_SHOTS/m4-condition-$theme.png"
  done
}

case "${1-}" in
  --dry-run) echo "Start $project at $base, test Viewer and Editor, save query, fire and recover alert, remove project"; exit 0 ;;
  --no-build) : "${PARKANA_APM_IMAGE:?Supply an existing Parkana image}"; test -s grafana/parkana-app/dist/module.js ;;
  '') timeout 600s grafana/parkana-datasource/scripts/build-frontend.sh --app --check ;;
  *) echo "Usage: $0 [--dry-run | --no-build]" >&2; exit 2 ;;
esac
tmp=$(mktemp -d)
export AGENT_BROWSER_SOCKET_DIR="$tmp"
password=$(openssl rand -hex 18)
cat >"$tmp/override.yaml" <<EOF
services:
  grafana:
    environment:
      GF_SECURITY_ADMIN_PASSWORD: "$password"
  parkana:
    image: "${PARKANA_APM_IMAGE:-$project-parkana}"
EOF
args+=(-f "$tmp/override.yaml")
started=1
compose up -d "${1:---build}"
wait_for 120 ready
# Capture only local test notifications on the private compose network.
compose exec -T samples node -e '
  require("http").createServer(async(req,res)=>{
    let body = "";
    for await (const chunk of req) body += chunk;
    console.log(body);
    res.end("ok");
  }).listen(33921)' >"$tmp/messages" &
pid=$!
admin folders -d '{"uid":"apm-smoke","title":"Parkana checks"}'
admin plugins/parkana-apm-app/settings -d '{"enabled":true,"pinned":true,"jsonData":{"folderUid":"apm-smoke","datasourceUid":"parkana","durationField":"duration_ms","uploadDelay":2}}'
admin v1/provisioning/contact-points -d '{"name":"Parkana local test","type":"webhook","settings":{"url":"http://samples:33921/alerts","httpMethod":"POST"}}'
session=${PARKANA_BROWSER_SESSION:-$project}
login Viewer
browser open "$app/logs?service=payments"
browser wait '[role=listitem][data-index]'
browser wait --fn '!/Save query|Create alert/.test(document.body.innerText)'
browser close
login Editor
push 10
wait_for 45 sample_visible
browser open "$app/regex?service=test-cart&timezone=utc"
browser wait '[role=listitem][data-index]'
browser find first '[role=listitem][data-index] [aria-label="Add to samples"]' click
browser wait --text 'Samples · 1'
browser eval 'Array.from(document.querySelectorAll(".apm-event [role=button]")).find(el=>el.innerText==="447 ms").click()'
browser wait --fn 'document.querySelector("#capture")?.value==="duration_ms" && document.querySelector("#capture-type")?.value==="duration" && Array.from(document.querySelectorAll("button")).some(b=>b.innerText==="Make field" && !b.disabled)'
click 'Make field'
browser wait --text 'Samples · 1 · 1 match'
browser wait --fn 'Array.from(document.querySelectorAll("button")).some(b=>b.innerText==="Save query" && !b.disabled)'
click 'Save query'
browser fill '#saved-title' 'Cart payment timing'
click Save
browser wait --text 'Saved to Grafana.'
browser press Escape
echo 'PASS Editor saved a query'
click 'Create alert on duration_ms'
browser click '[aria-label="Window"]'
click '1 minute'
browser fill '[aria-label="Threshold"]' 400
browser wait --fn 'document.querySelector("#rule-name").value.includes("highest duration_ms above 400 in 1 minute")'
click 'Continue in Grafana'
browser wait --fn 'document.querySelector("#group") && !document.querySelector("#group").disabled'
# Grafana moves the form while the Loki editor loads. Activate the named
# button directly once the folder is ready, then wait for the dialog.
browser wait --fn 'Array.from(document.querySelectorAll("button")).some(b=>b.innerText.trim()==="New evaluation group" && !b.disabled)'
browser eval 'Array.from(document.querySelectorAll("button")).find(b=>b.innerText.trim()==="New evaluation group").click()'
browser wait '#new-eval-group-name'
browser fill '#new-eval-group-name' 'Cart checks'
click '10s'
click 'Create'
browser wait --fn '!document.querySelector("#new-eval-group-name")'
browser wait --fn 'document.querySelectorAll("[role=combobox]").length >= 3'
contact=$(browser eval 'Array.from(document.querySelectorAll("[role=combobox]")).at(-1).id' | jq -er .)
browser click "#$contact"
click 'Parkana local test'
browser wait --fn 'Array.from(document.querySelectorAll("[role=combobox]")).some(x=>x.value==="Parkana local test")'
click Save
browser wait --fn 'location.pathname.endsWith("/view")'
uid=$(browser eval 'location.pathname.split("/").at(-2)' | jq -er .)
admin "ruler/grafana/api/v1/rule/$uid" | jq -e '.annotations.__parkana_context__ | fromjson | .delay==120 and .minutes==1' >/dev/null
push 2
wait_for 60 rule_state firing
browser open "$app/alerts"
browser wait --fn 'Array.from(document.querySelectorAll(".rule-value strong")).some(el=>el.textContent==="447")'
browser eval 'Array.from(document.querySelectorAll(".rule-value strong")).find(el=>el.textContent==="447").closest("[role=row]").querySelector("[aria-label^=\"More for\"]").click()'
browser wait --fn "document.querySelector('a[href*=\"matcher=__alert_rule_uid__%3D$uid\"]') !== null"
browser press Escape
click 'View matching logs'
browser wait --text 'payment failed in 447 ms'
browser open "$app/saved"
browser wait --text 'Cart payment timing'
browser find role button click --name 'Query details' --exact
browser wait --text 'Services · test-cart'
echo 'PASS firing alert, rule-specific silence link, evaluated logs and saved query details'
if [[ -n ${PARKANA_APM_SHOTS-} ]]; then capture_pages; fi
wait_for 100 rule_state inactive
jq -es 'any(.[]; .status=="firing" and (.message | contains("A=447")) and (.message | contains("parkana_context") | not))' "$tmp/messages" >/dev/null
echo 'PASS recovery and private webhook annotation'
