"""One Kafka message at a time per worker. No network work on import."""
import collections
import json
import math
import random
import re
import sqlite3
import sys
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

import snappy
from confluent_kafka import Consumer, KafkaException
from write_pb2 import WriteRequest

ROUTES = {
    "metrics": ("metrics", "http://mimir:9009/api/v1/push"),
    "logs": ("application-logs", "http://loki:3100/loki/api/v1/push"),
}
NAMES = {
    "host.cpu.utilization": "host_cpu_utilization_percent",
    "host.memory.utilization": "host_memory_utilization_percent",
    "network.bandwidth": "network_bandwidth_megabits_per_second",
    "network.packet_loss": "network_packet_loss_percent",
    "network.latency": "network_latency_milliseconds",
    "checkout.response_time": "checkout_response_time_milliseconds",
}


feedback = None
for base, dest in list(NAMES.items()):
    for width in (10,60):
        for field in ("min","max","sum","count","last"):
            NAMES[f"{base}.rollup{width}.{field}"] = f"{dest}_rollup_{width}s_{field}"


def attrs(obj):
    return {x["key"]:x["value"].get("stringValue") for x in obj.get("attributes", [])}


def decode(kind, raw):
    if not raw or len(raw)>1048576:
        raise ValueError("empty or oversized input")
    obj = json.loads(raw)
    suffix = kind.title()
    rows = []
    for group in obj["resource"+suffix]:
        resource = attrs(group["resource"])
        if resource.get("service.name") != "checkout-demo":
            raise ValueError("unknown service")
        for scope in group["scope"+suffix]:
            if kind == "metrics":
                if set(resource) != {"service.name"}:
                    raise ValueError("unknown resource dimension")
                for metric in scope["metrics"]:
                    name = NAMES[metric["name"]]
                    for point in metric["gauge"]["dataPoints"]:
                        labels = attrs(point)
                        if set(labels) != {"host.name"} or not re.fullmatch(r"server-[0-9]{4}", labels["host.name"]):
                            raise ValueError("unknown series dimension")
                        value = float(point["asDouble"])
                        if not math.isfinite(value):
                            raise ValueError("invalid gauge")
                        rows.append(((name,labels["host.name"]),int(point["timeUnixNano"])//1000000,value))
            else:
                for record in scope["logRecords"]:
                    level = record.get("severityText","").lower()
                    body = record["body"]["stringValue"]
                    if not isinstance(body,str) or len(body.encode())>16384:
                        raise ValueError("invalid log line")
                    rows.append((level if level in ("debug","error") else "other",
                                 int(record["timeUnixNano"]),body))
    if not rows or len(rows)>200 or any(t<=0 for _,t,_ in rows):
        raise ValueError("invalid batch size or timestamp")
    return rows


def encode(kind, rows):
    grouped = collections.defaultdict(list)
    for key, stamp, value in rows:
        grouped[key].append((stamp,value))
    if kind=="metrics":
        request = WriteRequest()
        for (name,host), values in grouped.items():
            series = request.timeseries.add()
            for label,value in [("__name__",name),("host_name",host),("service_name","checkout-demo")]:
                series.labels.add(name=label,value=value)
            for stamp,value in sorted(values):
                series.samples.add(timestamp=stamp,value=value)
        return snappy.compress(request.SerializeToString()), {
            "Content-Type":"application/x-protobuf","Content-Encoding":"snappy",
            "X-Prometheus-Remote-Write-Version":"0.1.0","User-Agent":"checkout-lab/1.0"}
    streams = [{"stream":{"service_name":"checkout-demo","region":"lab","level":level},
                "values":[[str(t),v] for t,v in sorted(values,key=lambda x:x[0])]}
               for level,values in grouped.items()]
    return json.dumps({"streams":streams}).encode(), {"Content-Type":"application/json"}


def post(url, body, headers):
    try:
        with urlopen(Request(url,body,headers),timeout=3) as response:
            return response.status
    except HTTPError as exc:
        exc.close()
        return exc.code
    except OSError:
        return 0


def signal(kind, **fields):
    print(json.dumps(dict(at=time.time(),route=kind,**fields)),flush=True)


def deliver(kind, rows, send=post, sleep=time.sleep, depth=0):
    body,headers = encode(kind,rows)
    for attempt in range(4):
        start = time.monotonic()
        status = send(ROUTES[kind][1],body,headers)
        if feedback is not None:
            feedback.report(status)
        signal(kind,status=status,items=len(rows),attempt=attempt+1,
               latency_ms=round(1000*(time.monotonic()-start),2))
        if status in (200,204):
            return None
        if status==413 and len(rows)>1 and depth<2:
            split = len(rows)//2
            left = deliver(kind,rows[:split],send,sleep,depth+1)
            right = deliver(kind,rows[split:],send,sleep,depth+1)
            return left or right
        if status in (400,413,422):
            return "HTTP "+str(status)
        if status not in (0,408,429) and status<500:
            break
        if attempt<3:
            sleep(random.uniform(.5,1)*2**attempt)
    raise RuntimeError("sink unavailable, offset uncommitted")


def quarantine(db, msg, reason):
    key=f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS rejects(id TEXT PRIMARY KEY, reason TEXT, payload BLOB)")
        db.execute("INSERT OR IGNORE INTO rejects VALUES(?,?,?)",(key,reason,msg.value()))
        if db.execute("SELECT count(*) FROM rejects").fetchone()[0]>100:
            raise RuntimeError("quarantine full, offset uncommitted")


def handle(kind, client, msg, db, writer=deliver):
    try:
        rows = decode(kind,msg.value())
    except (ValueError,KeyError,TypeError,AttributeError,OverflowError,RecursionError) as exc:
        reason="invalid OTLP "+type(exc).__name__
    else:
        reason=writer(kind,rows)
    if reason:
        quarantine(db,msg,reason)
        signal(kind,quarantined=True,reason=reason,offset=msg.offset())
    offsets=client.commit(message=msg,asynchronous=False)
    if any(o.error for o in offsets):
        raise RuntimeError("Kafka commit failed")


def run(kind):
    global feedback
    from control import Writer
    feedback=Writer(kind)
    db=sqlite3.connect("/data/rejects.db")
    client=Consumer({"bootstrap.servers":"kafka-bulk:9092","group.id":"lab-"+kind+"-v1",
                     "enable.auto.commit":False,"enable.auto.offset.store":False,
                     "auto.offset.reset":"earliest","allow.auto.create.topics":False,
                     "queued.max.messages.kbytes":4096,"max.poll.interval.ms":300000})
    try:
        client.subscribe([ROUTES[kind][0]])
        while True:
            msg=client.poll(1)
            if msg is None:
                feedback.report()
                continue
            if msg.error():
                raise KafkaException(msg.error())
            stamp=msg.timestamp()[1]
            feedback.lag=max(0,time.time()-stamp/1000) if stamp>0 else 0
            handle(kind,client,msg,db)
    finally:
        client.close()
        db.close()


if __name__=="__main__":
    if sys.argv[1:] not in (["metrics"],["logs"]):
        raise SystemExit("Specify metrics or logs")
    run(sys.argv[1])
