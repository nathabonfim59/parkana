"""Measure the Parkana HTTP requests behind Investigate on a disposable VM."""
import concurrent.futures
import gzip
import json
import random
import statistics
import sys
import time
import urllib.parse
import urllib.request

BASE = "http://127.0.0.1:33615"
SERVICES = "payments checkout gateway inventory auth notifications search catalog cart users billing shipping".split()
START = (int(time.time()) // 3600 - 1) * 3600
MID = START + 1800
random.seed(1)


def fetch(path, **params):
    url = BASE + "/loki/api/v1/" + path + "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.load(response)["data"]["result"]


def seed():
    for batch in range(120):
        streams = []
        for name in SERVICES:
            levels = {}
            for i in range(batch * 200000 // 120, (batch + 1) * 200000 // 120):
                ts = int((START + (i + random.random()) * .018) * 1e6) * 1000
                level = random.choices(["info", "warn", "error"], [94, 4, 2])[0]
                event = random.choice(["accepted", "captured", "reserved", "verified", "started", "cache miss", "retrying upstream", "finished", "queued"])
                line = f"{event} order={random.randrange(1000000)} user={random.randrange(100000)} path=/v1/{name}/{random.randrange(500)} took={random.randrange(900)}ms"
                levels.setdefault(level, []).append([str(ts), line, {"trace_id": "%032x" % random.getrandbits(128)}])
            for level, values in levels.items():
                streams.append({"stream": {"service_name": name, "job": name, "level": level, "env": "prod"}, "values": values})
        body = gzip.compress(json.dumps({"streams": streams}).encode(), 1)
        request = urllib.request.Request(BASE + "/loki/api/v1/push", body, {"Content-Type": "application/json", "Content-Encoding": "gzip"})
        for _ in range(20):
            try:
                urllib.request.urlopen(request, timeout=30).read()
                break
            except urllib.error.HTTPError as err:
                if err.code != 429:
                    raise
                time.sleep(1)
        else:
            raise RuntimeError("push retries exhausted")


def measure(name, call):
    call()
    times = []
    for _ in range(7):
        before = time.perf_counter()
        rows = call()
        times.append(1000 * (time.perf_counter() - before))
    print(f"{name}: median {statistics.median(times):.1f} ms, rows {rows}", flush=True)


def read(task):
    selector, start, end, direction = task
    result = fetch("query_range", query=selector, start=str(start), end=str(end), limit=1000, direction=direction)
    return sum(len(stream["values"]) for stream in result)


time.sleep(2)
seed()
for _ in range(60):
    time.sleep(5)
    count = fetch("query", query='sum(count_over_time({service_name=~".+"}[1h]))', time=str(START+3600))
    if count and int(float(count[0]["value"][1])) == 2400000:
        break
else:
    raise RuntimeError("did not observe all 2400000 lines")
print("All 2400000 rows visible", flush=True)
if "--fields" in sys.argv:
    # Instant queries over one service, 200,000 records per hour.
    line = '{service_name="payments"} |= "took=" |~ "took=[0-9]+ms"'
    parsed = line + ' | regexp "user=(?P<customer>[0-9]+).*took=(?P<elapsed>[0-9]+)ms" | drop __error__'
    for minutes in [5, 15, 30]:
        window = f" [{minutes}m]"
        u = parsed + ' | unwrap elapsed | __error__=""' + window
        split = parsed + ' | customer!="" | unwrap elapsed | __error__=""' + window
        for label, query in {
            "count": f"sum(count_over_time({line}{window}))",
            "distinct": f"count(sum by (customer) (count_over_time({parsed}{window})))",
            "sum": f"sum(sum_over_time({u}))",
            "average": f"avg_over_time({u}) by ()",
            "min": f"min_over_time({u}) by ()",
            "max": f"max_over_time({u}) by ()",
            "p95": f"quantile_over_time(0.95, {u}) by ()",
            "top100": f"topk(100, max_over_time({split}) by (customer))",
        }.items():
            def instant():
                result = fetch("query", query=query, time=START+3600)
                if not result:
                    raise ValueError("No samples for " + query)
                return len(result)
            try:
                measure(f"{minutes}m {label}", instant)
            except urllib.error.HTTPError as err:
                print(label, err.code, err.read()[:200], flush=True)
    sys.exit()
for key, parallel in [("service_name", 6), ("job", 3)]:
    with concurrent.futures.ThreadPoolExecutor(parallel) as pool:
        for n in (1, 3, 6, 12):
            selectors = ['{%s="%s"}' % (key, s) for s in SERVICES[:n]]
            first = [(q, MID-15, MID, "backward") for q in selectors] + [(q, MID, MID+20, "forward") for q in selectors]
            measure(f"{key} {n} services first 35 seconds", lambda: sum(pool.map(read, first)))
        later = [(q, MID+20, MID+21, "forward") for q in selectors]
        measure(f"{key} 12 services next second", lambda: sum(pool.map(read, later)))
measure("30 minute volume strips", lambda: len(fetch("index/volume_range", query='{service_name=~".+",level=~".*"}', start=MID-900, end=MID+900, step=30, limit=2000, targetLabels="service_name,level")))
