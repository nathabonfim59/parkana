#!/bin/bash
# Run against the seeded apm.yaml stack with an already signed-in browser.
# Usage: bash scripts/smoke-panels.sh <isolated-agent-browser-session> <Grafana URL>
set -euo pipefail
session=${1:?Pass a named agent-browser session}
grafana=${2:?Pass the Grafana base URL}
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi' EXIT

browser() {
  timeout 25s agent-browser --session "$session" "$@" &
  pid=$!
  wait "$pid"
  pid=
}

browser set viewport 1500 1400
browser open "$grafana/a/parkana-apm-app/services?timezone=utc"
browser wait '[role=cell] a'
browser find role link click --name '通知 / 50% #?' --exact
browser wait --fn 'decodeURIComponent(location.pathname).endsWith("/services/通知 / 50% #?")'
browser reload
browser wait --text 'Parkana · 通知 / 50% #?'
browser wait --text 'Latest errors'
browser back
browser wait '[role=cell] a'
browser wait --fn 'Array.from(document.querySelectorAll("[role=cell] a")).some(a=>decodeURIComponent(a.pathname).endsWith("/services/通知 / 50% #?"))'
echo "PASS service URL round trip"
browser find role button click --name Service --exact
browser wait --fn 'document.querySelector("[role=cell] a").textContent === "auth"'
browser find role link click --name payments --exact
browser wait --fn 'location.pathname.endsWith("/services/payments") && document.querySelectorAll(".u-over").length >= 2'
echo "PASS sorted service link"

browser find first '[role=listitem][data-index]' click
browser wait '[aria-label="Event details"]'
browser wait --fn 'document.querySelector("[aria-label=\"Event details\"]").innerText.includes("Metadata")'
echo "PASS log details"
browser click 'button[aria-label="Event actions"]'
browser wait --text 'Zoom to this minute'
# The menu repositions as Grafana measures it. Activate the item by name.
browser eval 'Array.from(document.querySelectorAll("body *")).reverse().find(el=>el.innerText==="Zoom to this minute").click()'
browser wait --fn '(()=>{const p = new URLSearchParams(location.search); return p.get("to")-p.get("from")===60000})()'
echo "PASS line menu"
browser back
browser wait --fn 'document.querySelectorAll(".u-over").length >= 2 && document.querySelector(".u-over").clientWidth > 0'

position() {
  browser eval "(() => {const r=document.querySelector('.u-over').getBoundingClientRect();return Math.round($1)})()"
}
left=$(position 'r.x+r.width*0.3')
right=$(position 'r.x+r.width*0.7')
y=$(position 'r.y+r.height/2')
browser mouse move "$left" "$y"
browser wait --fn 'Array.from(document.querySelectorAll(".u-cursor-x")).filter(el=>{
  const fraction=el.getBoundingClientRect().left-el.parentNode.getBoundingClientRect().left;
  return Math.abs(fraction/el.parentNode.clientWidth-0.3)<0.02;
}).length>=2'
echo "PASS shared cursor"
browser mouse down left
browser mouse move "$right" "$y"
browser mouse up left
browser wait --fn '(() => {
  const p=new URLSearchParams(location.search);
  const span=p.get("to")-p.get("from");
  const utc=new Date(Number(p.get("from"))).toISOString().slice(11,19);
  const picker=document.querySelector("button[aria-label^=\"Time range selected\"]");
  const caption=Array.from(document.querySelectorAll(".apm-note span[title]")).find(el=>el.title.includes(utc+" to"));
  return span>1300000 && span<1600000 && picker?.innerText.includes(utc) && caption?.innerText.includes(utc.slice(0,5)+" to");
})()'
echo "PASS zoom updates UTC picker and caption"
