"""Read-only Loki probe. Offline by default, --live contacts localhost."""
import argparse
import json
import time
from urllib.parse import urlencode
from urllib.request import urlopen

BASE = "http://127.0.0.1:3100"
QUERY = '{service_name="checkout-demo",region="lab"}'
LABELS = {"service_name", "region", "level"}


def fetch(url):
    with urlopen(url, timeout=5) as response:
        return response.read().decode()


def probe(get, require_data=False):
    if get(BASE + "/ready").strip() != "ready":
        raise ValueError("Unexpected readiness response")
    end = time.time_ns()
    params = {"query": QUERY, "start": end-300_000_000_000, "end": end,
              "direction": "backward", "limit": 50}
    result = json.loads(get(BASE + "/loki/api/v1/query_range?" + urlencode(params)))
    if result.get("status") != "success" or result["data"]["resultType"] != "streams":
        raise ValueError("LogQL query did not return a successful stream response")
    count = 0
    for item in result["data"]["result"]:
        labels = item["stream"]
        if set(labels) != LABELS or labels["level"] not in ("debug", "error", "other"):
            raise ValueError("Unexpected stream labels. Check the writer allowlist.")
        if labels["service_name"] != "checkout-demo" or labels["region"] != "lab":
            raise ValueError("Stream does not match the checkout selector")
        for row in item["values"]:
            if not isinstance(row, list) or len(row) < 2 or not isinstance(row[1], str):
                raise ValueError("Malformed log entry")
            if not params["start"] <= int(row[0]) <= end:
                raise ValueError("Timestamp is outside the five-minute window")
            count += 1
    if require_data and not count:
        raise ValueError("No recent checkout logs. Check Step 6 and event timestamps.")
    return count


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--live", action="store_true")
    p.add_argument("--require-data", action="store_true")
    args = p.parse_args()
    if args.require_data and not args.live:
        p.error("--require-data needs --live")
    if not args.live:
        print("Offline plan. No HTTP requests sent.")
        print("GET", BASE+"/ready")
        print("LogQL over the latest five minutes:", QUERY)
    else:
        try:
            n = probe(fetch, args.require_data)
        except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as exc:
            raise SystemExit("Loki probe failed: "+str(exc))
        print("Readiness and query succeeded. Recent checkout lines returned (up to 50):", n)
