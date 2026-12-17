"""Offline by default. Live checks read local Mimir only."""
import argparse
import json
from urllib.parse import urlencode
from urllib.request import urlopen

BASE = 'http://127.0.0.1:9009'
QUERY = BASE + '/prometheus/api/v1/query?'
CPU = 'host_cpu_utilization_percent{service_name="checkout-demo"}'


def get(url):
    with urlopen(url, timeout=4) as response:
        return response.read().decode()


def probe(fetch, require_data=False):
    fetch(BASE+'/ready')  # urlopen raises on non-2xx
    print('Readiness endpoint responded.')
    for expr in ('vector(1)', CPU):
        payload = json.loads(fetch(QUERY+urlencode({'query': expr})))
        if payload.get('status') != 'success' or payload['data']['resultType'] != 'vector':
            raise ValueError('Unexpected query response for '+expr)
        rows = payload['data']['result']
        if expr == 'vector(1)':
            if len(rows) != 1 or float(rows[0]['value'][1]) != 1:
                raise ValueError('PromQL control query failed')
            print('PromQL control query passed.')
        elif not rows:
            if require_data:
                raise ValueError('No current checkout CPU samples. Check the Step 6 writer and timestamps.')
            print('No current checkout CPU samples. This is expected before Step 6.')
        else:
            print('Checkout CPU series returned:',len(rows))


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--live',action='store_true')
    p.add_argument('--require-data',action='store_true')
    args=p.parse_args()
    if args.require_data and not args.live:
        p.error('--require-data needs --live')
    if args.live:
        try:
            probe(get,args.require_data)
        except (OSError,KeyError,ValueError,IndexError,TypeError) as exc:
            raise SystemExit('Mimir check failed: '+str(exc))
    else:
        print('Offline plan only. No requests sent.')
        print('GET', BASE+'/ready')
        print('PromQL queries:', 'vector(1)', 'and', CPU)
