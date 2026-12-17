"""Synthetic checkout source. Default mode previews payloads without any I/O to services."""
import argparse
import json
import os
import random
import sqlite3
import time
import uuid
from urllib.request import Request, urlopen

GAUGES = [
    ("host.cpu.utilization", "%", 15, 90),
    ("host.memory.utilization", "%", 30, 88),
    ("network.bandwidth", "Mbit/s", 10, 950),
    ("network.packet_loss", "%", 0, 3),
    ("network.latency", "ms", 1, 150),
    ("checkout.response_time", "ms", 30, 500),
]
RESOURCE = {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout-demo"}}]}


def options(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--role", choices=["preview", "bulk", "critical"], default="preview")
    p.add_argument("--send", action="store_true", help="Explicitly enable delivery for a single role")
    p.add_argument("--scenario", default=os.getenv("SCENARIO", "normal"),
                   choices=["normal", "spike", "cardinality", "failure", "combined"])
    for name, default in [("metrics", 100), ("logs", 10), ("seconds", 60),
                          ("start", 10), ("length", 20), ("factor", 2), ("seed", 42)]:
        p.add_argument("--"+name, type=int, default=os.getenv(name.upper(), str(default)))
    a = p.parse_args(argv)
    if a.send != (a.role != "preview"):
        p.error("use --send with either --role bulk or --role critical")
    if min(a.metrics, a.logs, a.start, a.seconds) < 0 or min(a.length, a.factor) < 1:
        p.error("rates, start and duration must be nonnegative. Length and factor must be positive")
    if (a.metrics+a.logs)*a.factor > 20000:
        p.error("lab limit is 20,000 combined records per tick including the configured factor")
    if not a.send and (not a.seconds or a.seconds > 3600):
        p.error("preview requires 1 to 3600 simulated seconds")
    return a


def active(a, t, kind):
    return a.scenario in (kind, "combined") and a.start <= t < a.start+a.length


def attr(k, v):
    return {"key": k, "value": {"stringValue": v}}


def batches(a, t, stamp, run):
    rng = random.Random(a.seed+t)
    factor = a.factor if active(a, t, "spike") else 1
    for signal, rate in (("metrics", a.metrics), ("logs", a.logs)):
        for offset in range(0, rate*factor, 100):
            records = []
            for i in range(offset, min(offset+100, rate*factor)):
                labels = [attr("host.name", f"server-{i//6:04d}")]
                if active(a, t, "cardinality") and i % 5 == 0:
                    labels.append(attr("request.id", f"{run}-{signal}-{t}-{i}"))
                if signal == "metrics":
                    name, unit, lo, hi = GAUGES[i % len(GAUGES)]
                    point = dict(timeUnixNano=str(stamp), attributes=labels,
                                 asDouble=round(rng.uniform(lo, hi), 2))
                    records.append(dict(name=name, unit=unit, gauge={"dataPoints":[point]}))
                else:
                    error = (i+t) % 10 == 0 or (active(a,t,"failure") and i%2==0)
                    records.append(dict(timeUnixNano=str(stamp), attributes=labels,
                                        severityNumber=17 if error else 5,
                                        severityText="ERROR" if error else "DEBUG",
                                        body={"stringValue": "Payment timeout" if error else "Checkout received"}))
            if signal == "metrics":
                obj = {"resourceMetrics":[{"resource":RESOURCE,"scopeMetrics":[{"metrics":records}]}]}
            else:
                obj = {"resourceLogs":[{"resource":RESOURCE,"scopeLogs":[{"logRecords":records}]}]}
            yield signal, obj, len(records)


def critical(a, t, stamp, run, final=False):
    common = dict(source="checkout-demo", region="lab", unix_ns=str(stamp), run=run)
    if t == a.start and active(a,t,"failure"):
        yield "critical-events", dict(common, id=f"{run}-event-{t}", kind="payment_gateway_unavailable")
    if (t+1)%10 == 0 or final:
        begin = t//10*10
        failed = sum(8 if active(a,j,"failure") else 1 for j in range(begin,t+1))
        yield "critical-inputs", dict(common, id=f"{run}-count-{begin}", sequence=begin//10,
             duration_s=t-begin+1, attempts=100*(t-begin+1), failures=failed)


def preview(a):
    summary = dict(metrics=0, logs=0, tagged_metrics=0, tagged_logs=0,
                   attempts=0, failures=0, direct_events=0, count_windows=0)
    examples = {}
    for t in range(a.seconds):
        stamp = 1700000000000000000+t*10**9
        for signal, obj, n in batches(a,t,stamp,"preview"):
            summary[signal] += n
            summary["tagged_"+signal] += json.dumps(obj).count('"request.id"')
            entry = obj["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0] if signal=="metrics" else obj["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
            if signal not in examples or t==a.start:
                examples[signal] = entry
        for topic, event in critical(a,t,stamp,"preview",t==a.seconds-1):
            if topic=="critical-inputs":
                summary["count_windows"] += 1
                summary["attempts"] += event["attempts"]
                summary["failures"] += event["failures"]
                if event["failures"]*100 > event["attempts"]*5:
                    examples["above_threshold"] = event
            else:
                summary["direct_events"] += 1
            examples.setdefault(topic,event)
    return {"scenario":a.scenario, "generated":summary, "examples":examples}


def enqueue(db, items):
    with db:
        if db.execute("SELECT count(*) FROM pending").fetchone()[0]+len(items)>10000:
            raise RuntimeError("Critical journal full. Restore Kafka and replay before continuing.")
        db.executemany("INSERT INTO pending VALUES (?,?)",[(k,json.dumps(v)) for k,v in items])


def drain(db, producer):
    for seq, topic, payload in db.execute("SELECT rowid,* FROM pending ORDER BY rowid LIMIT 10").fetchall():
        receipts = []
        producer.produce(topic, key="checkout-demo/lab", value=payload,
                         on_delivery=lambda err,msg, current=receipts: current.append(err))
        if producer.flush(2) or receipts != [None]:
            print("Unconfirmed, retaining",topic,flush=True)
            return
        with db:
            db.execute("DELETE FROM pending WHERE rowid=?", (seq,))
        print("Kafka acknowledged",topic,json.loads(payload)["id"],flush=True)


def send_bulk(signal, obj):
    data = json.dumps(obj).encode()
    if len(data)>1048576:
        raise ValueError("OTLP request exceeds lab limit")
    req = Request("http://otel-collector:4318/v1/"+signal,data,{"Content-Type":"application/json"})
    with urlopen(req,timeout=1) as r:
        response = json.loads(r.read() or b"{}")
        if response.get("partialSuccess"):
            print("Collector partial response",response, flush=True)


def live(a):
    run = uuid.uuid4().hex
    if a.role == "critical":
        from confluent_kafka import Producer
        db = sqlite3.connect("/data/outbox.db")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE IF NOT EXISTS pending(topic TEXT, payload TEXT)")
        producer = Producer({"bootstrap.servers":"kafka-critical:9092","acks":"all",
                             "enable.idempotence":True,"message.timeout.ms":1500,
                             "allow.auto.create.topics":False})
        drain(db,producer)
    t = 0
    while not a.seconds or t<a.seconds:
        start = time.monotonic()
        stamp = time.time_ns()
        if a.role == "critical":
            enqueue(db,list(critical(a,t,stamp,run,t+1==a.seconds)))
            drain(db,producer)
        else:
            sent = 0
            for signal, obj, n in batches(a,t,stamp,run):
                try:
                    send_bulk(signal,obj)
                    sent += n
                except OSError as exc:
                    print("Bulk send failed, skipping remainder of tick",exc,flush=True)
                    break
            print("tick",t,"items in successful HTTP requests",sent,flush=True)
        t += 1
        time.sleep(max(0,1-(time.monotonic()-start)))
    if a.role=="critical" and db.execute("SELECT count(*) FROM pending").fetchone()[0]:
        raise SystemExit("Pending journal entries retained for next start")


if __name__=="__main__":
    args = options()
    if args.send:
        live(args)
    else:
        print(json.dumps(preview(args),indent=2))
