"""Preview OTLP/HTTP JSON by default. --send posts synthetic examples to loopback."""
import argparse
import json
import time
from urllib.request import Request, urlopen

def attribute(key, value):
    return {"key":key, "value":{"stringValue":value}}

def examples():
    stamp = str(time.time_ns())
    resource = {"attributes":[attribute("service.name","checkout-demo")]}
    bad = attribute("request.id", "REMOVE-ME")
    def gauge(name, attributes):
        point = {"timeUnixNano":stamp,"attributes":attributes,"asDouble":72.5}
        return {"name":name,"gauge":{"dataPoints":[point]}}
    metrics = [gauge("host.cpu.utilization",[attribute("host.name","server-0000")]),
               gauge("demo.rejected",[bad])]
    record = {"timeUnixNano":stamp,"severityText":"INFO","attributes":[bad],
              "body":{"stringValue":"Checkout demo received"}}
    return {
        "metrics":{"resourceMetrics":[{"resource":resource,"scopeMetrics":[{"metrics":metrics}]}]},
        "logs":{"resourceLogs":[{"resource":resource,"scopeLogs":[{"logRecords":[record]}]}]}
    }

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--send',action='store_true')
    args=parser.parse_args()
    for signal, obj in examples().items():
        endpoint='http://127.0.0.1:4318/v1/'+signal
        if not args.send:
            print(endpoint, json.dumps(obj,indent=2))
            continue
        request=Request(endpoint,json.dumps(obj).encode(),{'Content-Type':'application/json'})
        with urlopen(request,timeout=5) as response:
            print(signal,response.status,response.read().decode())
